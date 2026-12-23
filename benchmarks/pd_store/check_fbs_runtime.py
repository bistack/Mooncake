"""Check the FBS NVMe/RDMA runtime inside a producer before model startup."""

import ctypes
import os


def main():
    for lib in ("libibverbs.so.1", "librdmacm.so.1"):
        ctypes.CDLL(lib)
    if not os.access("/dev/infiniband/rdma_cm", os.R_OK | os.W_OK):
        raise RuntimeError("FBS requires access to /dev/infiniband/rdma_cm")
    print("FBS RDMA libraries and rdma_cm device accessible", flush=True)


if __name__ == "__main__":
    main()
