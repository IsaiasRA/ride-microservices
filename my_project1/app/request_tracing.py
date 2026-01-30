from flask import g, request
import logging
import uuid
import re


UUID_RE = re.compile(
    r'^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}'\
    r'-[89ab][a-f0-9]{3}-[a-f0-9]{12}$', re.I
)


def attach_request_id():
    request_id = request.headers.get('X-Request-Id') \
              or request.headers.get('x-request-id')

    if not request_id or not UUID_RE.fullmatch(request_id):
        request_id = str(uuid.uuid4())

    g.request_id = request_id


def add_request_id_header(response):
    request_id = getattr(g, 'request_id', None)
    if request_id:
        response.headers['X-Request-Id'] = request_id

    return response


def get_request_id():
    return getattr(g, 'request_id', 'no-request')


class RequestIdAdapter(logging.LoggerAdapter):
    def process(self, msg, kwargs):
        extra = kwargs.setdefault('extra', {})
        extra['request_id'] = get_request_id()
        return msg, kwargs


def init_request_tracing(*apps):
    for app in apps:
        app.before_request(attach_request_id)
        app.after_request(add_request_id_header)
