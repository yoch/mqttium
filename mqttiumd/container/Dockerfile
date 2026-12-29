# The broker in an image that takes the place of `eclipse-mosquitto`: the same
# folders, the same account and the same command. From `mqttiumd/`:
#
#   docker build -f container/Dockerfile -t mqttiumd .
FROM rust:1.97.0-slim-trixie AS build
# The toolchain of the image, which is that of rust-toolchain.toml: nothing
# else is downloaded for the lints and the format.
ENV RUSTUP_TOOLCHAIN=1.97.0
RUN apt-get update && apt-get install -y --no-install-recommends python3
WORKDIR /mqttiumd
COPY . .
RUN cargo build --profile dist --locked -p mqttiumd --bin mqttiumd \
 && strip --strip-debug target/dist/mqttiumd \
 && python3 debian/third-party-licences.py > target/third-party-licences.txt

FROM debian:trixie-slim
LABEL org.opencontainers.image.title="mqttiumd" \
      org.opencontainers.image.description="MQTT 5.0 and 3.1.1 broker" \
      org.opencontainers.image.source="https://github.com/yoch/mqttium" \
      org.opencontainers.image.licenses="Apache-2.0"
# The clients of Mosquitto are there for the health checks and the commands
# that call them inside the container.
RUN apt-get update \
 && apt-get install -y --no-install-recommends mosquitto-clients \
 && rm -rf /var/lib/apt/lists/* \
 && groupadd --system --gid 1883 mosquitto \
 && useradd --system --uid 1883 --gid 1883 --no-create-home --home-dir /nonexistent \
      --shell /usr/sbin/nologin mosquitto \
 && install -d -o mosquitto -g mosquitto \
      /mosquitto /mosquitto/config /mosquitto/data /mosquitto/log \
 && ln -s /usr/bin/mqttiumd /usr/sbin/mosquitto
COPY --from=build /mqttiumd/target/dist/mqttiumd /usr/bin/
COPY --from=build /mqttiumd/target/third-party-licences.txt /mqttiumd/debian/copyright \
     /usr/share/doc/mqttiumd/
COPY container/docker-entrypoint.sh /
COPY container/mosquitto.conf /mosquitto/config/
COPY container/mosquitto.conf /mosquitto-no-auth.conf
VOLUME ["/mosquitto/data", "/mosquitto/log"]
EXPOSE 1883
ENTRYPOINT ["/docker-entrypoint.sh"]
CMD ["mosquitto", "-c", "/mosquitto/config/mosquitto.conf"]
