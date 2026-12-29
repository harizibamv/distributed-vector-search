// Measures hnswlib in the same way as cmd/annbench, for comparison. hnswlib is not part of the product.
//
//   git clone --depth 1 --branch v0.9.0 https://github.com/nmslib/hnswlib
//   g++ -O3 -march=native -std=c++17 -I hnswlib -o bench main.cpp
//   ./bench sift_base.fvecs sift_query.fvecs sift_groundtruth.ivecs [threads]
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <thread>
#include <vector>

#include "hnswlib/hnswlib.h"

template <class T>
std::vector<T> read(const char* path, int& dim) {
  std::ifstream f(path, std::ios::binary);
  if (!f) {
    fprintf(stderr, "cannot open %s\n", path);
    exit(1);
  }
  std::vector<T> out;
  int d;
  f.read(reinterpret_cast<char*>(&d), 4);
  f.seekg(0, std::ios::end);
  out.reserve(size_t(f.tellg()) / (4 * (d + 1L)) * d);  // growing would need twice the memory
  f.seekg(0);
  while (f.read(reinterpret_cast<char*>(&d), 4)) {
    dim = d;
    size_t at = out.size();
    out.resize(at + d);
    f.read(reinterpret_cast<char*>(&out[at]), 4L * d);
  }
  return out;
}

double since(std::chrono::steady_clock::time_point t) {
  return std::chrono::duration<double>(std::chrono::steady_clock::now() - t).count();
}

int main(int argc, char** argv) {
  if (argc < 4) return 2;
  const int k = 10, threads = argc > 4 ? atoi(argv[4]) : 8;
  int dim, qdim, width;
  auto base = read<float>(argv[1], dim);
  auto q = read<float>(argv[2], qdim);
  auto truth = read<unsigned>(argv[3], width);
  const size_t n = base.size() / dim, nq = q.size() / dim;

  hnswlib::L2Space space(dim);
  auto start = std::chrono::steady_clock::now();
  hnswlib::HierarchicalNSW<float> index(&space, n, 16, 200, 1);
  std::atomic<size_t> next{0};
  std::vector<std::thread> pool;
  for (int t = 0; t < threads; t++)
    pool.emplace_back([&] {
      for (size_t i; (i = next++) < n;) index.addPoint(&base[i * dim], i);
    });
  for (auto& t : pool) t.join();
  printf("hnswlib: %zu vectors, %d dimensions, M=16, efConstruction=200\nbuild: %.1f s with %d threads\n", n, dim, since(start), threads);
  printf("| ef | recall@10 | queries/s (1 thread) |\n|---|---|---|\n");
  for (int ef : {10, 20, 50, 100, 200, 400}) {
    index.setEf(ef);
    size_t found = 0;
    start = std::chrono::steady_clock::now();
    for (size_t i = 0; i < nq; i++) {
      auto res = index.searchKnn(&q[i * dim], k);
      for (; !res.empty(); res.pop())
        for (int j = 0; j < k; j++) found += truth[i * width + j] == res.top().second;
    }
    printf("| %d | %.4f | %.0f |\n", ef, double(found) / (nq * k), nq / since(start));
  }
}
