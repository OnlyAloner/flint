# syntax=docker/dockerfile:1
FROM ubuntu:26.04 AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
      g++ cmake ninja-build libgtest-dev libbenchmark-dev ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
# x86-64-v2 keeps the image portable; build with -DFLINT_ARCH=native for benchmarks.
RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DFLINT_ARCH=x86-64-v2 \
      -DCMAKE_EXE_LINKER_FLAGS="-static-libstdc++ -static-libgcc" \
    && ninja -C build flint-engine flint-tests \
    && ./build/flint-tests --gtest_brief=1

FROM ubuntu:26.04
RUN useradd --system --uid 10001 flint && mkdir /data && chown flint /data
COPY --from=build /src/build/flint-engine /usr/local/bin/flint-engine
USER flint
VOLUME /data
EXPOSE 9130
HEALTHCHECK --interval=10s --timeout=2s --start-period=20s \
  CMD bash -c 'exec 3<>/dev/tcp/127.0.0.1/9130' || exit 1
ENTRYPOINT ["flint-engine", "--bind", "0.0.0.0", "--port", "9130", "--journal", "/data/flint.journal"]
