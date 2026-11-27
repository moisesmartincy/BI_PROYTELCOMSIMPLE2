FROM apache/superset:3.1.0

USER root
RUN pip install --no-cache-dir psycopg2-binary

# Script de inicialización
COPY init_superset.sh /init_superset.sh
RUN chmod +x /init_superset.sh

USER superset
ENV FLASK_APP=superset

ENTRYPOINT ["/bin/bash", "/init_superset.sh"]
