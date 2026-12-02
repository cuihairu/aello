// Raw AF_UNIX probe: no duct, pure POSIX sockets. Answers two questions the
// failing macOS nightly raises:
//   1. Do plain AF_UNIX echo round-trips work on this runner at all?
//   2. How many 16-byte frames can a sender push into a UDS socket before
//      blocking (kernel buffer capacity), and how long does a blocked send
//      take to time out — the "2000-frame spray" in
//      test_channel_pending_channel_count_capped depends on this.
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

static const char* kPath = "/tmp/duct_raw_probe.sock";

static int make_uds_socket() {
  int fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
  if (fd < 0) { perror("socket"); exit(2); }
  return fd;
}

static void print_bufs(const char* tag, int fd) {
  int snd = 0, rcv = 0;
  socklen_t len = sizeof(snd);
  ::getsockopt(fd, SOL_SOCKET, SO_SNDBUF, &snd, &len);
  len = sizeof(rcv);
  ::getsockopt(fd, SOL_SOCKET, SO_RCVBUF, &rcv, &len);
  std::printf("  [%s] SO_SNDBUF=%d SO_RCVBUF=%d\n", tag, snd, rcv);
}

// 1. plain echo: server thread accepts, reads one message, echoes it.
static int probe_echo() {
  ::unlink(kPath);
  int lfd = make_uds_socket();
  struct sockaddr_un addr {};
  addr.sun_family = AF_UNIX;
  std::snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", kPath);
  if (::bind(lfd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) != 0) {
    perror("bind"); return 3;
  }
  if (::listen(lfd, 4) != 0) { perror("listen"); return 3; }

  std::thread server([&] {
    int cfd = ::accept(lfd, nullptr, nullptr);
    if (cfd < 0) { perror("accept"); return; }
    char buf[256];
    ssize_t r = ::recv(cfd, buf, sizeof(buf), 0);
    if (r < 0) { perror("server recv"); ::close(cfd); return; }
    ssize_t w = ::send(cfd, buf, static_cast<size_t>(r), 0);
    if (w < 0) perror("server send");
    ::close(cfd);
  });

  int cfd = make_uds_socket();
  if (::connect(cfd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) != 0) {
    perror("connect"); return 3;
  }
  const char* msg = "raw-hello";
  if (::send(cfd, msg, std::strlen(msg), 0) < 0) { perror("client send"); return 3; }
  char buf[256];
  ssize_t r = ::recv(cfd, buf, sizeof(buf), 0);
  if (r < 0) { perror("client recv"); return 3; }
  int rc = (r == static_cast<ssize_t>(std::strlen(msg)) &&
            std::memcmp(buf, msg, r) == 0) ? 0 : 4;
  std::printf("  [echo] recv %zd bytes, match=%s\n", r, rc == 0 ? "yes" : "NO");
  ::close(cfd);
  server.join();
  ::close(lfd);
  ::unlink(kPath);
  return rc;
}

// 16-byte "frame": 4-byte big-endian length + 12 bytes filler.
static void fill_frame(char* p, int i) {
  std::uint32_t n = htonl(12u);
  std::memcpy(p, &n, 4);
  std::snprintf(p + 4, 12, "f-%08d", i % 100000000);
}

// 2. spray: server pushes 2000 16-byte frames; the client intentionally does
// not read until the sender is blocked (or finished). Prints how many sends
// completed pre-read and how long the final blocked send waited.
static int probe_spray() {
  ::unlink(kPath);
  int lfd = make_uds_socket();
  struct sockaddr_un addr {};
  addr.sun_family = AF_UNIX;
  std::snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", kPath);
  if (::bind(lfd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) != 0) {
    perror("bind"); return 3;
  }
  if (::listen(lfd, 4) != 0) { perror("listen"); return 3; }

  constexpr int kFrames = 2000;
  int sent_before_block = 0;
  long block_ms = -1;
  std::thread server([&] {
    int cfd = ::accept(lfd, nullptr, nullptr);
    if (cfd < 0) { perror("accept"); return; }
    print_bufs("spray server", cfd);
    // 5s receive timeout: a blocked send returns instead of hanging forever.
    struct timeval tv {5, 0};
    ::setsockopt(cfd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    char frame[16];
    for (int i = 1; i <= kFrames; ++i) {
      fill_frame(frame, i);
      ssize_t w = ::send(cfd, frame, sizeof(frame), 0);
      if (w < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
          auto t0 = std::chrono::steady_clock::now();
          // timed out; wait out the remainder for measurement
          ::poll(nullptr, 0, 0);
          block_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                         std::chrono::steady_clock::now() - t0).count();
          std::printf("  [spray] send #%d blocked (EAGAIN after 5s SO_SNDTIMEO)\n", i);
        } else {
          std::printf("  [spray] send #%d failed: %s\n", i, strerror(errno));
        }
        break;
      }
      sent_before_block = i;
    }
    std::printf("  [spray] completed sends before block/finish: %d\n",
                sent_before_block);
    ::close(cfd);
  });

  int cfd = make_uds_socket();
  if (::connect(cfd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) != 0) {
    perror("connect"); return 3;
  }
  print_bufs("spray client", cfd);
  // Give the server 1.5s to push as many frames as the buffer absorbs.
  ::poll(nullptr, 0, 1500);
  // Now drain everything the server sent.
  int frames = 0;
  char buf[4096];
  for (;;) {
    struct pollfd p {cfd, POLLIN, 0};
    int rc = ::poll(&p, 1, 300);
    if (rc <= 0) break;
    ssize_t r = ::recv(cfd, buf, sizeof(buf), 0);
    if (r <= 0) break;
    frames += static_cast<int>(r / 16);
  }
  std::printf("  [spray] client drained %d frames\n", frames);
  server.join();
  ::close(cfd);
  ::close(lfd);
  ::unlink(kPath);
  return (frames >= 1500) ? 0 : 5;
}

// 3. setsockopt(SO_RCVTIMEO / SO_SNDTIMEO) matrix. The duct wire layer applies
// a per-call timeout before every send()/recv() and macOS runners EINVAL some
// of these (nightly trace: "setsockopt(timeout) failed: Invalid argument
// (fd=4 RCV ms=0)"). This probe maps exactly which (socket state x timeval)
// combinations XNU rejects so the wire layer's best-effort fallback is
// grounded in observed behavior, not Linux intuition.
// macos-15 runner result (run 46979848941): fresh / connected / send-buffer-
// full sockets accept every timeout including the {0,0} clear; only after the
// peer closes does setsockopt EINVAL — for both zero and positive timevals.
// The nightly echo tests lost this race: the server echoes and closes before
// the client's first recv applies its (zero) timeout.
static int try_timeout(const char* tag, int fd, int opt, long sec, long usec) {
  // Field-by-field with casts: Darwin's suseconds_t is int, Linux's is long —
  // brace-init narrows and -Wc++11-narrowing rejects the non-constant long on
  // macOS while accepting it on Linux.
  struct timeval tv;
  tv.tv_sec = static_cast<time_t>(sec);
  tv.tv_usec = static_cast<suseconds_t>(usec);
  errno = 0;
  int rc = ::setsockopt(fd, SOL_SOCKET, opt, &tv, sizeof(tv));
  std::string note;
  if (rc != 0) note = std::string(" errno=").append(strerror(errno));
  std::printf("  [%s] setsockopt(%s, {%ld,%ld}) -> %d%s\n", tag,
              opt == SO_RCVTIMEO ? "RCVTIMEO" : "SNDTIMEO", sec, usec, rc,
              note.c_str());
  return rc;
}

static int probe_setsockopt() {
  ::unlink(kPath);
  int lfd = make_uds_socket();
  struct sockaddr_un addr {};
  addr.sun_family = AF_UNIX;
  std::snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", kPath);
  if (::bind(lfd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) != 0) {
    perror("bind"); return 3;
  }
  if (::listen(lfd, 4) != 0) { perror("listen"); return 3; }

  std::thread server([&] {
    int cfd = ::accept(lfd, nullptr, nullptr);
    if (cfd < 0) { perror("accept"); return; }
    // Hold the peer's data unread so its send buffer can be filled.
    ::poll(nullptr, 0, 1200);
    ::close(cfd);
  });

  // A. fresh unconnected socket
  int a = make_uds_socket();
  try_timeout("A fresh", a, SO_RCVTIMEO, 0, 0);
  try_timeout("A fresh", a, SO_SNDTIMEO, 0, 0);
  try_timeout("A fresh", a, SO_RCVTIMEO, 1, 0);
  try_timeout("A fresh", a, SO_SNDTIMEO, 29, 999000);
  ::close(a);

  int cfd = make_uds_socket();
  if (::connect(cfd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) != 0) {
    perror("connect"); return 3;
  }
  // B. connected, peer alive and silent
  try_timeout("B connected", cfd, SO_RCVTIMEO, 0, 0);
  try_timeout("B connected", cfd, SO_RCVTIMEO, 1, 0);
  try_timeout("B connected", cfd, SO_SNDTIMEO, 29, 999000);

  // C. send buffer full: O_NONBLOCK sends until EAGAIN, then set SNDTIMEO
  int fl = ::fcntl(cfd, F_GETFL, 0);
  ::fcntl(cfd, F_SETFL, fl | O_NONBLOCK);
  char frame[16];
  int filled = 0;
  while (filled < 4000) {
    ssize_t w = ::send(cfd, frame, sizeof(frame), 0);
    if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
    ++filled;
  }
  ::fcntl(cfd, F_SETFL, fl);
  std::printf("  [C sndbuf-full] filled %d frames then EAGAIN\n", filled);
  try_timeout("C sndbuf-full", cfd, SO_SNDTIMEO, 29, 999000);
  try_timeout("C sndbuf-full", cfd, SO_RCVTIMEO, 0, 0);

  // wait out the server hold, then it closes: peer-disconnected state
  ::poll(nullptr, 0, 1300);
  // D. peer closed
  try_timeout("D peer-closed", cfd, SO_RCVTIMEO, 0, 0);
  try_timeout("D peer-closed", cfd, SO_SNDTIMEO, 1, 0);
  ::close(cfd);
  server.join();
  ::close(lfd);
  ::unlink(kPath);
  // The matrix is observational: any setsockopt outcome is a valid answer
  // (the table above is the point), so only socket-level breakage upstream
  // fails the probe via the early returns.
  return 0;
}

int main() {
  std::printf("== raw uds echo ==\n");
  int rc1 = probe_echo();
  std::printf("== raw uds spray ==\n");
  int rc2 = probe_spray();
  std::printf("== raw uds setsockopt matrix ==\n");
  int rc3 = probe_setsockopt();
  std::printf("== probe done: echo=%s spray=%s setsockopt=%s ==\n",
              rc1 == 0 ? "ok" : "FAIL", rc2 == 0 ? "ok" : "FAIL",
              rc3 == 0 ? "ok" : "FAIL");
  return (rc1 == 0 && rc2 == 0 && rc3 == 0) ? 0 : 1;
}
