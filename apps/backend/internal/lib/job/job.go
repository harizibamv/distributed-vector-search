// Package job runs long operations in the background. The outbox in PostgreSQL is the source of truth, and Redis
// only distributes the work, so losing Redis delays jobs but does not lose them.
package job

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/hibiken/asynq"
	"github.com/rs/zerolog"

	"vectordb/internal/config"
	"vectordb/internal/model"
	"vectordb/internal/repository"
	"vectordb/internal/vector"
)

const (
	relayBatch    = 50
	purgeInterval = time.Hour
	// resendAfter must be longer than any job may take.
	resendAfter = 40 * time.Minute
	jobTimeout  = 30 * time.Minute
	maxRetry    = 10
	queue       = "vectordb"
	cycleLimit  = 30 * time.Second
)

// Worker relays events and handles them.
type Worker struct {
	repo   *repository.Jobs
	store  vector.Store
	log    zerolog.Logger
	now    func() time.Time
	poll   time.Duration
	client *asynq.Client
	insp   *asynq.Inspector
	server *asynq.Server
	stop   context.CancelFunc
	done   chan struct{}
}

// New returns a worker that has not started yet.
func New(c *config.Config, repo *repository.Jobs, store vector.Store, log zerolog.Logger, now func() time.Time) *Worker {
	opt := asynq.RedisClientOpt{Addr: c.Redis.Address, Password: c.Redis.Password}
	w := &Worker{
		repo: repo, store: store, log: log, now: now, poll: c.Worker.PollInterval, done: make(chan struct{}),
		client: asynq.NewClient(opt), insp: asynq.NewInspector(opt),
	}
	w.server = asynq.NewServer(opt, asynq.Config{
		Concurrency: c.Worker.Concurrency, Queues: map[string]int{queue: 1}, ShutdownTimeout: c.Server.ShutdownTimeout,
		TaskCheckInterval: c.Worker.PollInterval, Logger: logger{log}, LogLevel: asynq.WarnLevel,
		RetryDelayFunc: func(n int, _ error, _ *asynq.Task) time.Duration { return min(time.Second<<min(n, 6), time.Minute) },
	})
	return w
}

// Start begins relaying and handling.
func (w *Worker) Start() error {
	mux := asynq.NewServeMux()
	for _, t := range []string{model.TopicCollectionCreate, model.TopicCollectionDelete, model.TopicShardMove, model.TopicSnapshotCreate} {
		mux.HandleFunc(t, w.handle)
	}
	if err := w.server.Start(mux); err != nil {
		return fmt.Errorf("job: start: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	w.stop = cancel
	go w.loop(ctx)
	return nil
}

// Stop finishes running jobs. Jobs that do not end in time go back to the queue.
func (w *Worker) Stop() {
	w.server.Stop() // take no new work
	w.stop()
	<-w.done
	w.server.Shutdown()
	_ = w.client.Close()
	_ = w.insp.Close()
}

func (w *Worker) loop(ctx context.Context) {
	defer close(w.done)
	tick := time.NewTicker(w.poll)
	defer tick.Stop()
	var purged time.Time
	failing := false // log an outage once, not at every attempt
	for {
		for {
			n, err := w.repo.Relay(ctx, relayBatch, w.now(), w.enqueue)
			if err != nil && ctx.Err() == nil && !failing {
				w.log.Warn().Err(err).Msg("cannot relay events; will keep trying")
			}
			failing = err != nil
			if err != nil || n < relayBatch {
				break
			}
		}
		if now := w.now(); now.Sub(purged) >= purgeInterval && ctx.Err() == nil {
			purged = now
			w.maintain(ctx, now)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (w *Worker) maintain(ctx context.Context, now time.Time) {
	ctx, cancel := context.WithTimeout(ctx, cycleLimit)
	defer cancel()
	if n, err := w.repo.Resend(ctx, now.Add(-resendAfter)); err != nil {
		w.log.Warn().Err(err).Msg("cannot look for lost jobs")
	} else if n > 0 {
		w.log.Warn().Int64("events", n).Msg("sending events again whose jobs never finished")
	}
	if err := w.repo.Purge(ctx, now); err != nil {
		w.log.Warn().Err(err).Msg("cannot delete old records")
	}
}

// enqueue is safe to repeat: the event's ID is also the task's ID.
func (w *Worker) enqueue(ctx context.Context, e *model.Event) error {
	b, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("job: encode: %w", err)
	}
	send := func() error {
		_, err := w.client.EnqueueContext(ctx, asynq.NewTask(e.Topic, b), asynq.TaskID(e.ID.String()), asynq.Queue(queue),
			asynq.MaxRetry(maxRetry), asynq.Timeout(jobTimeout))
		return err
	}
	if err = send(); !errors.Is(err, asynq.ErrTaskIDConflict) {
		return err
	}
	info, err := w.insp.GetTaskInfo(queue, e.ID.String())
	if err != nil || info.State != asynq.TaskStateArchived {
		return nil //nolint:nilerr // the task is already queued or has just finished
	}
	// It used up its retries, but could not record that. Start again.
	if err := w.insp.DeleteTask(queue, e.ID.String()); err != nil {
		return fmt.Errorf("job: remove archived task: %w", err)
	}
	return send()
}

func (w *Worker) handle(ctx context.Context, t *asynq.Task) error {
	var e model.Event
	if err := json.Unmarshal(t.Payload(), &e); err != nil {
		return fmt.Errorf("job: decode: %w: %w", err, asynq.SkipRetry)
	}
	log := w.log.With().Stringer("operation_id", e.ID).Str("topic", e.Topic).Logger()
	ok, err := w.repo.Begin(ctx, e.ID)
	if err != nil {
		return fmt.Errorf("job: begin: %w", err)
	}
	if !ok {
		log.Info().Msg("operation already finished")
		return nil
	}
	status, err := w.run(ctx, &e)
	retried, _ := asynq.GetRetryCount(ctx)
	if err != nil && retried < maxRetry && !errors.Is(err, vector.ErrInvalid) {
		log.Warn().Err(err).Int("attempt", retried+1).Msg("operation failed; will try again")
		return err
	}
	failure := ""
	if err != nil {
		log.Error().Err(err).Msg("operation failed")
		failure = err.Error()
		if e.Topic == model.TopicCollectionCreate || e.Topic == model.TopicCollectionDelete {
			status = model.StatusFailed // can be deleted again
		}
	}
	if err := w.repo.Finish(ctx, &e, w.now(), failure, status); err != nil {
		return fmt.Errorf("job: finish: %w", err)
	}
	log.Info().Bool("ok", failure == "").Msg("operation finished")
	return nil
}

// run does the work and returns the collection's new state. Every step can be repeated.
func (w *Worker) run(ctx context.Context, e *model.Event) (string, error) {
	step := func(s string) error { return w.repo.Step(ctx, e.ID, s) }
	switch e.Topic {
	case model.TopicCollectionCreate:
		id, err := uuid.Parse(e.Target)
		if err != nil {
			return "", fmt.Errorf("%w: target", vector.ErrInvalid)
		}
		c, err := w.repo.Collection(ctx, id)
		if err != nil {
			return "", err
		}
		if c == nil {
			return "", fmt.Errorf("%w: the collection does not exist", vector.ErrInvalid)
		}
		def, err := c.Definition()
		if err != nil {
			return "", fmt.Errorf("%w: %w", vector.ErrInvalid, err)
		}
		if err := step("creating shards"); err != nil {
			return "", err
		}
		return model.StatusActive, w.store.Create(ctx, *def)
	case model.TopicCollectionDelete:
		if err := step("deleting shards"); err != nil {
			return "", err
		}
		return model.StatusDeleted, w.store.Drop(ctx, e.Target)
	case model.TopicShardMove:
		var m vector.ShardMove
		if err := json.Unmarshal(e.Data, &m); err != nil {
			return "", fmt.Errorf("%w: move", vector.ErrInvalid)
		}
		if err := step("copying the replica"); err != nil {
			return "", err
		}
		return "", w.store.MoveShard(ctx, m)
	case model.TopicSnapshotCreate:
		if err := step("writing the snapshot"); err != nil {
			return "", err
		}
		return "", w.store.Snapshot(ctx, e.Target, e.ID.String())
	}
	return "", fmt.Errorf("%w: unknown topic", vector.ErrInvalid)
}

type logger struct{ zerolog.Logger }

func (l logger) Debug(a ...any) { l.Logger.Debug().Msg(fmt.Sprint(a...)) }
func (l logger) Info(a ...any)  { l.Logger.Info().Msg(fmt.Sprint(a...)) }
func (l logger) Warn(a ...any)  { l.Logger.Warn().Msg(fmt.Sprint(a...)) }
func (l logger) Error(a ...any) { l.Logger.Error().Msg(fmt.Sprint(a...)) }
func (l logger) Fatal(a ...any) { l.Logger.Error().Msg(fmt.Sprint(a...)) }
