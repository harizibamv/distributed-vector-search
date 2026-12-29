package server

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func TestStopsInReverseOrderAndFinishesRequests(t *testing.T) {
	a := NewApp(zerolog.Nop())
	var order []string
	add := func(n string) { a.OnStop(n, func(context.Context) error { order = append(order, n); return nil }) }
	inside, release := make(chan struct{}), make(chan struct{})
	add("database")
	add("jobs")
	addr, err := a.Listen("api", &http.Server{Addr: "127.0.0.1:0", ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(inside)
		<-release
		_, _ = io.WriteString(w, "done")
	})})
	require.NoError(t, err)
	body := make(chan string, 1)
	go func() {
		res, err := http.Get("http://" + addr.String())
		if err != nil {
			body <- err.Error()
			return
		}
		b, _ := io.ReadAll(res.Body)
		body <- string(b)
	}()
	<-inside
	stopped := make(chan error, 1)
	go func() { stopped <- a.Stop(5 * time.Second) }()
	require.Eventually(t, func() bool { _, err := http.Get("http://" + addr.String()); return err != nil }, 3*time.Second, 5*time.Millisecond)
	require.Empty(t, order, "stores stay open while a request runs")
	close(release)
	require.NoError(t, <-stopped)
	require.Equal(t, "done", <-body)
	require.Equal(t, []string{"jobs", "database"}, order)
}

func TestFailedStartReleasesWhatWasStarted(t *testing.T) {
	a := NewApp(zerolog.Nop())
	closed := false
	boom := errors.New("boom")
	err := a.Run(context.Background(), time.Second, func() error {
		a.OnStop("pool", func(context.Context) error { closed = true; return nil })
		return boom
	})
	require.ErrorIs(t, err, boom)
	require.True(t, closed)
}

func TestSIGTERMStopsTheProcess(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no SIGTERM; CI runs this on Linux")
	}
	if os.Getenv("SIGNAL_CHILD") == "1" {
		ctx, cancel := SignalContext(context.Background())
		defer cancel()
		_, _ = os.Stdout.WriteString("ready")
		<-ctx.Done()
		os.Exit(42)
	}
	cmd := exec.Command(os.Args[0], "-test.run=TestSIGTERMStopsTheProcess")
	cmd.Env = append(os.Environ(), "SIGNAL_CHILD=1")
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	_, err = io.ReadFull(out, make([]byte, 5))
	require.NoError(t, err)
	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
	_ = cmd.Wait()
	require.Equal(t, 42, cmd.ProcessState.ExitCode())
}
