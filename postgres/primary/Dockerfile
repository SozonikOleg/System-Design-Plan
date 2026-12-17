FROM postgres:16-alpine
COPY docker-entrypoint-initdb.d/ /docker-entrypoint-initdb.d/
COPY conf/ /etc/postgresql/
RUN chmod +x /docker-entrypoint-initdb.d/*.sh
CMD ["postgres", "-c", "config_file=/etc/postgresql/postgresql.conf"]
