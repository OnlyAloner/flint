#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

#include "server.hpp"

namespace {

flint::Server* g_server = nullptr;

void on_signal(int) {
  if (g_server) g_server->stop();
}

[[noreturn]] void usage(int code) {
  std::fprintf(code ? stderr : stdout,
               "usage: flint-engine [options]\n"
               "  --bind ADDR            listen address (127.0.0.1)\n"
               "  --port N               TCP port (9130)\n"
               "  --symbols N            number of instruments (3)\n"
               "  --max-price N          price ticks per book, <= 262144 (262144)\n"
               "  --orders-per-book N    order pool size per book (524288)\n"
               "  --journal FILE         input journal; replayed on start\n"
               "  --durability MODE      none | write | fsync   (write)\n"
               "  --snapshot-mb N        snapshot + rotate the journal past N MiB (256)\n"
               "  --busy-poll            never sleep (lowest latency, burns 2 cores)\n"
               "  --no-conflate          one BookLevel per level per input (default: per batch)\n"
               "  --cpu-match N          pin matching thread to cpu N\n"
               "  --cpu-io N             pin I/O thread to cpu N\n"
               "  --verbose              per-second stats and session log on stderr\n");
  std::exit(code);
}

}  // namespace

int main(int argc, char** argv) {
  flint::ServerConfig cfg;
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    auto next = [&]() -> const char* {
      if (i + 1 >= argc) usage(2);
      return argv[++i];
    };
    if (a == "--bind") cfg.bind = next();
    else if (a == "--port") cfg.port = std::uint16_t(std::atoi(next()));
    else if (a == "--symbols") cfg.engine.symbols = std::uint32_t(std::atoi(next()));
    else if (a == "--max-price") cfg.engine.max_price_ticks = std::uint32_t(std::atoi(next()));
    else if (a == "--orders-per-book") cfg.engine.orders_per_book = std::uint32_t(std::atoi(next()));
    else if (a == "--journal") cfg.journal_path = next();
    else if (a == "--snapshot-mb") cfg.snapshot_bytes = std::strtoull(next(), nullptr, 10) << 20;
    else if (a == "--durability") {
      const std::string m = next();
      if (m == "none") cfg.durability = flint::Durability::None;
      else if (m == "write") cfg.durability = flint::Durability::Write;
      else if (m == "fsync") cfg.durability = flint::Durability::Fsync;
      else usage(2);
    } else if (a == "--busy-poll") cfg.busy_poll = true;
    else if (a == "--no-conflate") cfg.conflate = false;
    else if (a == "--cpu-match") cfg.cpu_match = std::atoi(next());
    else if (a == "--cpu-io") cfg.cpu_io = std::atoi(next());
    else if (a == "--verbose" || a == "-v") cfg.verbose = true;
    else if (a == "--help" || a == "-h") usage(0);
    else usage(2);
  }
  if (cfg.durability == flint::Durability::None) cfg.journal_path.clear();
  if (cfg.engine.symbols == 0 || cfg.engine.max_price_ticks < 2 || cfg.engine.max_price_ticks > (1u << 18) ||
      cfg.engine.orders_per_book == 0) {
    std::fprintf(stderr, "flint: bad book configuration\n");
    return 2;
  }

  try {
    flint::Server server(cfg);
    g_server = &server;
    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);
    server.run();
  } catch (const std::exception& e) {
    std::fprintf(stderr, "flint: fatal: %s\n", e.what());
    return 1;
  }
  return 0;
}
