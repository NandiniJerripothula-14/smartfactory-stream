FROM confluentinc/cp-kafka-connect:7.4.0
USER root
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-mqtt:latest
USER appuser
