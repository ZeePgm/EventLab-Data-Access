"""CUDA Runtime positive and negative admission probe for the bound visible device."""
import ctypes as ct
import json
import sys


cuda = ct.WinDLL(sys.argv[1])
calls = []


def ok(name, *args):
    result = getattr(cuda, name)(*args)
    calls.append((name, result))
    if result != 0:
        raise RuntimeError(f"{name} returned {result}")


count = ct.c_int()
ok("cudaGetDeviceCount", ct.byref(count))
if count.value != 1:
    raise RuntimeError(f"expected one visible bound device, got {count.value}")
rejected = cuda.cudaSetDevice(count)
if rejected != 101:
    raise RuntimeError(f"invalid device returned {rejected}, expected cudaErrorInvalidDevice")
cuda.cudaGetLastError()
ok("cudaSetDevice", ct.c_int(0))
n = 4096
host = ct.c_void_p()
device = ct.c_void_p()
alias = ct.c_void_p()
expected = bytes((37 * i + 91) % 256 for i in range(n))
try:
    ok("cudaHostAlloc", ct.byref(host), ct.c_size_t(n), ct.c_uint(2))
    ok("cudaHostGetDevicePointer", ct.byref(alias), host, ct.c_uint(0))
    ok("cudaMalloc", ct.byref(device), ct.c_size_t(n))
    ct.memmove(host, expected, n)
    ok("cudaMemcpy", device, host, ct.c_size_t(n), ct.c_int(1))
    ct.memset(host, 0, n)
    ok("cudaMemcpy", host, device, ct.c_size_t(n), ct.c_int(2))
    ok("cudaDeviceSynchronize")
    if ct.string_at(host, n) != expected or not alias:
        raise RuntimeError("mapped buffer or independent byte roundtrip mismatch")
finally:
    if device:
        ok("cudaFree", device)
    if host:
        ok("cudaFreeHost", host)
    ok("cudaDeviceReset")
print(json.dumps(dict(bytes_verified=n, invalid_device_exit=rejected, calls=calls)))
