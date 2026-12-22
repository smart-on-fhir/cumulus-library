FROM python:3.14 
COPY . /app
WORKDIR /app

ARG LIBRARY_VERSION
RUN [ -z "$LIBRARY_VERSION" ] || sed -i "s/1\!0\.0\.0/$LIBRARY_VERSION/" /app/cumulus_library/__init__.py
RUN grep __version__ /app/cumulus_library/__init__.py

RUN pip install /app
RUN rm -r /app

ENV CUMULUS_LIBRARY_STUDY_DIR=/studies

ENTRYPOINT ["cumulus-library"]