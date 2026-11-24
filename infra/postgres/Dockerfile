FROM postgres:16-alpine
RUN apk add --no-cache py3-pip py3-psycopg2 \
    && python3 -m venv --system-site-packages /opt/patroni \
    && /opt/patroni/bin/pip install --no-cache-dir 'patroni[etcd3]==4.1.3'
RUN install -d -o postgres -g postgres -m 0700 /var/lib/postgresql/wal-archive
COPY archive_wal.py patroni.yml start.sh replication-role.sh /etc/patroni/
USER postgres
ENTRYPOINT ["/bin/sh", "/etc/patroni/start.sh"]
