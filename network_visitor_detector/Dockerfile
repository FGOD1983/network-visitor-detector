FROM ghcr.io/home-assistant/base-python:3.14-alpine3.24
WORKDIR /app
COPY rootfs/app/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY rootfs/app/ /app/
RUN chmod a+x /app/run.sh
CMD [ "/app/run.sh" ]
