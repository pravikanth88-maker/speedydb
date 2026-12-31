// Memory bandwidth and random-access rate on this machine (Phase 3, step 0).
// Read: sum of a 2 GB u64 array; copy: 1 GB to 1 GB; random: dependent-free gathers into 1 GB.
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <omp.h>
#include <time.h>
static double now(){struct timespec t;clock_gettime(CLOCK_MONOTONIC,&t);return t.tv_sec+t.tv_nsec*1e-9;}
int main(){
  size_t n=(size_t)256<<20; // 256M u64 = 2 GB
  uint64_t *a=aligned_alloc(64,n*8),*b=aligned_alloc(64,n/2*8);
  #pragma omp parallel for
  for(size_t i=0;i<n;i++)a[i]=i*2654435761u;
  #pragma omp parallel for
  for(size_t i=0;i<n/2;i++)b[i]=0;
  for(int threads=1;threads<=16;threads*=2){
    omp_set_num_threads(threads);
    double best=1e9; uint64_t s=0;
    for(int r=0;r<3;r++){double t=now();uint64_t x=0;
      #pragma omp parallel for reduction(+:x)
      for(size_t i=0;i<n;i++)x+=a[i];
      t=now()-t;if(t<best)best=t;s+=x;}
    double bc=1e9;
    for(int r=0;r<3;r++){double t=now();
      #pragma omp parallel for
      for(size_t i=0;i<n/2;i++)b[i]=a[i]+1;
      t=now()-t;if(t<bc)bc=t;}
    // random reads: 64M independent loads into the 2 GB array
    size_t m=64<<20; double br=1e9;
    for(int r=0;r<3;r++){double t=now();uint64_t x=0;
      #pragma omp parallel for reduction(+:x)
      for(size_t i=0;i<m;i++){uint64_t h=(i*0x9E3779B97F4A7C15ull)>>36; x+=a[h&(n-1)];}
      t=now()-t;if(t<br)br=t;s+=x;}
    printf("threads %2d  read %5.1f GB/s  copy %5.1f GB/s (r+w)  random %6.0f M loads/s  (%llu)\n",
      threads, n*8/best/1e9, n/2*16/bc/1e9, m/br/1e6, (unsigned long long)(s&1));
  }
  return 0;
}
