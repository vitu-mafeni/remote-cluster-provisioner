// burn: a CUDA load that proves a GPU keeps working. Used by the rehearsal as the "customer job" and as the "platform job".
//   burn --device N [--seconds S] [--hb FILE] [--rate FILE]
// every second it appends the epoch to --hb (only when a kernel finished in that second: a stalled GPU stops the
// heartbeat) and "epoch kernels" to --rate; it prints the visible device count and the UUID of the device it uses.
// Exit codes: 0 finished, 2 invalid device (not visible), 3 CUDA error while running.
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <unistd.h>
#include <cuda_runtime.h>

__global__ void burn(float *a, int n, int iters) {
  int i = blockIdx.x * blockDim.x + threadIdx.x;
  if (i < n) {
    float x = a[i];
    for (int k = 0; k < iters; k++) x = x * 1.0000001f + 0.5f;
    a[i] = x;
  }
}

static void uuid_str(const cudaUUID_t &u, char *out) {
  unsigned char b[16];
  memcpy(b, u.bytes, 16);
  sprintf(out, "GPU-%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x", b[0], b[1], b[2], b[3], b[4], b[5],
          b[6], b[7], b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15]);
}

int main(int argc, char **argv) {
  int dev = 0;
  double seconds = 60;
  const char *hb = nullptr, *rate = nullptr;
  for (int i = 1; i < argc - 1; i++) {
    if (!strcmp(argv[i], "--device")) dev = atoi(argv[i + 1]);
    else if (!strcmp(argv[i], "--seconds")) seconds = atof(argv[i + 1]);
    else if (!strcmp(argv[i], "--hb")) hb = argv[i + 1];
    else if (!strcmp(argv[i], "--rate")) rate = argv[i + 1];
  }
  int count = 0;
  cudaError_t e = cudaGetDeviceCount(&count);
  if (e != cudaSuccess) { printf("burn: cudaGetDeviceCount: %s\n", cudaGetErrorString(e)); return 3; }
  printf("burn: visible devices: %d\n", count);
  if (dev >= count) { printf("burn: invalid device ordinal %d (only %d visible)\n", dev, count); return 2; }
  if ((e = cudaSetDevice(dev)) != cudaSuccess) { printf("burn: cudaSetDevice: %s\n", cudaGetErrorString(e)); return 2; }
  cudaDeviceProp p;
  cudaGetDeviceProperties(&p, dev);
  char u[64];
  uuid_str(p.uuid, u);
  printf("burn: using device %d: %s %s\n", dev, p.name, u);
  fflush(stdout);

  const int n = 1 << 22;
  float *a;
  if ((e = cudaMalloc(&a, n * sizeof(float))) != cudaSuccess) { printf("burn: cudaMalloc: %s\n", cudaGetErrorString(e)); return 3; }
  cudaMemset(a, 0, n * sizeof(float));
  time_t start = time(nullptr), last = start;
  long kernels = 0, total = 0;
  while (difftime(time(nullptr), start) < seconds) {
    burn<<<(n + 255) / 256, 256>>>(a, n, 40000);
    if ((e = cudaDeviceSynchronize()) != cudaSuccess) { printf("burn: kernel failed: %s\n", cudaGetErrorString(e)); return 3; }
    kernels++; total++;
    time_t now = time(nullptr);
    if (now != last) {
      if (hb) { FILE *f = fopen(hb, "a"); if (f) { fprintf(f, "%ld\n", (long)now); fclose(f); } }
      if (rate) { FILE *f = fopen(rate, "a"); if (f) { fprintf(f, "%ld %ld\n", (long)now, kernels); fclose(f); } }
      kernels = 0; last = now;
    }
  }
  printf("burn: done, %ld kernels\n", total);
  return 0;
}
