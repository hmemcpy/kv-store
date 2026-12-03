# Exploration only: does this kernel count context switches per task?
import os
r1, w1 = os.pipe()
r2, w2 = os.pipe()
pid = os.fork()
if pid == 0:
    for _ in range(2000):
        os.read(r1, 1)
        os.write(w2, b"x")
    os._exit(0)
for _ in range(2000):
    os.write(w1, b"x")
    os.read(r2, 1)
os.waitpid(pid, 0)
for line in open("/proc/self/status"):
    if "ctxt" in line:
        print(line.strip())
