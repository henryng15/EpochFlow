// LD_PRELOAD shim for TaskBinary tests: turns prctl(PR_SET_DUMPABLE, 0) into a
// no-op, so that a test without privileges can read the running task's /proc
// files. Every other call goes to the C library.

#include <dlfcn.h>
#include <sys/prctl.h>

#include <cstdarg>

extern "C" int prctl(int option, ...) noexcept {
  va_list args;
  va_start(args, option);
  unsigned long a[4];
  for (unsigned long& value : a) value = va_arg(args, unsigned long);
  va_end(args);
  if (option == PR_SET_DUMPABLE) return 0;
  const auto real = reinterpret_cast<int (*)(int, ...)>(::dlsym(RTLD_NEXT, "prctl"));
  return real(option, a[0], a[1], a[2], a[3]);
}
