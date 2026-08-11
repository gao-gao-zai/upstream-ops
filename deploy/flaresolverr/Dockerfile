FROM flaresolverr/flaresolverr:latest

USER root
COPY patch_flaresolverr.py /tmp/patch_flaresolverr.py
RUN python /tmp/patch_flaresolverr.py && rm /tmp/patch_flaresolverr.py
USER flaresolverr
