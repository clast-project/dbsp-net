# DbspNet control service — the engine container for ivm-bench (DbspNet's analogue of
# Feldera's pipeline-manager). Build from the REPO ROOT as context; engineered-wood is
# restored from nuget.org during `dotnet publish` (no git submodule needed):
#
#   docker build -f src/DbspNet.Server/Dockerfile -t dbspnet-server \
#     --build-arg SOURCE_COMMIT="$(git describe --always --match= --abbrev=40 --dirty)" .
#
# SOURCE_COMMIT is what a checkpoint records as the build that wrote it (.git is not in the build
# context). Without it the image is stamped with a hash of its assemblies: a rebuild from the same
# source restores its checkpoints, any other build refuses them (docs/persistence.md, "Format
# compatibility"). A release adds --build-arg RELEASE=<version>.
#
# At runtime it serves /deploy /resume /wait /pause /stats /healthz on :8080 and reads
# input Delta tables + writes output Delta tables at the paths given in the deploy spec
# (mounted, e.g. /data/raw/delta and /data/processed/dbspnet).

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
# ReadyToRun needs a runtime identifier. TARGETARCH is set by BuildKit (docker buildx, and
# docker build by default); the classic builder leaves it empty, so fall back to the build
# stage's own architecture, which is the target's when not cross-building.
ARG TARGETARCH
ARG SOURCE_COMMIT=""
ARG RELEASE=""
WORKDIR /src
COPY . .
# ReadyToRun precompiles the engine to native code, so a fresh process (a restart included)
# starts from compiled code rather than tier-0 JIT: the first batch after a restore drains in
# ~263 ms instead of ~460 ms at SF=3, W=12 (docs/design-durable-state.md, issue #8).
RUN arch="${TARGETARCH:-$(dpkg --print-architecture)}" \
 && case "$arch" in \
      arm64) rid=linux-arm64 ;; \
      amd64) rid=linux-x64 ;; \
      *) echo "unsupported architecture: $arch" >&2; exit 1 ;; \
    esac \
 && dotnet publish src/DbspNet.Server/DbspNet.Server.csproj -c Release -o /app \
      -r "$rid" --self-contained false -p:PublishReadyToRun=true \
      -p:DbspNetCommit="$SOURCE_COMMIT" -p:DbspNetRelease="$RELEASE"

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /app .
ENV ASPNETCORE_URLS=http://+:8080
# Count calls for tiering from the first one instead of after a 100 ms quiet period: a first
# batch keeps reaching new operators, so by default hot code can stay below tier 1 for
# seconds. Batch-1 drain -25 to -28% at SF=3, W=12; Nexmark throughput neutral
# (docs/design-durable-state.md, issue #8). Override with -e DOTNET_TC_CallCountingDelayMs=100.
ENV DOTNET_TC_CallCountingDelayMs=0
# DATAS (the GC's dynamic heap-count adaptation) off: on Linux it doubles batch 1's gen2
# collections. Off, TPC-DI batch-1 processing at SF=3 W=12 goes 13.67 -> 11.89 s through
# ivm-bench's harness, with the same allocation and outputs (docs/design-tpcdi-batch1.md).
# Native macOS .NET 10 shows no effect. Override with -e DOTNET_GCDynamicAdaptationMode=1.
ENV DOTNET_GCDynamicAdaptationMode=0
EXPOSE 8080
ENTRYPOINT ["dotnet", "DbspNet.Server.dll"]
