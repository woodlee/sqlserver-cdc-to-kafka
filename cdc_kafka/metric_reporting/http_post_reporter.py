import argparse
import json
import logging
import os
import threading
import urllib.parse

from jinja2 import StrictUndefined, Template
from jinja2.sandbox import SandboxedEnvironment
import requests

from . import reporter_base

from typing import TYPE_CHECKING, Optional, Dict, Any, TypeVar, Type

if TYPE_CHECKING:
    from .metrics import Metrics

logger = logging.getLogger(__name__)


HttpPostReporterType = TypeVar('HttpPostReporterType', bound='HttpPostReporter')


class HttpPostReporter(reporter_base.ReporterBase):
    def __init__(self, url: str, template: Optional[Template], headers: Dict[str, str]) -> None:
        self._url: str = url
        self._template: Optional[Template] = template
        self._headers: Dict[str, str] = headers

    def emit(self, metrics: 'Metrics') -> None:
        t = threading.Thread(target=self._post, args=(metrics.as_dict(),), name='HttpPostReporter')
        t.daemon = True
        t.start()

    def _post(self, metrics_dict: Dict[str, Any]) -> None:
        if self._template:
            body = self._template.render(metrics=metrics_dict)
        else:
            body = json.dumps(metrics_dict, default=HttpPostReporter.json_serialize_datetimes)

        try:
            # No redirects: they could forward auth headers to a different host.
            resp = requests.post(self._url, data=body, headers=self._headers, timeout=10.0, allow_redirects=False)
            resp.raise_for_status()
            logger.debug('Posted metrics to %s with code %s', self._url, resp.status_code)
        except requests.exceptions.RequestException as e:
            logger.warning('Failed to post metrics to %s: %s', self._url, e)

    @staticmethod
    def add_arguments(parser: argparse.ArgumentParser) -> None:
        parser.add_argument('--http-metrics-url', default=os.environ.get('HTTP_METRICS_URL'),
                            help='URL to target when publishing process metrics metadata via the HttpPostReporter.')
        parser.add_argument('--http-metrics-allow-insecure', action='store_true',
                            default=os.environ.get('HTTP_METRICS_ALLOW_INSECURE', '').lower() in ('1', 'true', 'yes'),
                            help='Permit a plain http:// HTTP_METRICS_URL (metrics and auth headers sent unencrypted).')
        parser.add_argument('--http-metrics-headers', default=os.environ.get('HTTP_METRICS_HEADERS'), type=json.loads,
                            help='Optional JSON object of HTTP headers k:v pairs to send along with the POST when '
                                 'publishing process metrics via the HttpPostReporter.')
        parser.add_argument('--http-metrics-template', default=os.environ.get('HTTP_METRICS_TEMPLATE'),
                            help='An optional Jinja2 template used to create the HTTP POST body when publishing '
                                 'process metrics via the HttpPostReporter. It may reference the fields defined in '
                                 'the metric_reporting.metrics.Metrics class.')

    @classmethod
    def construct_with_options(cls: Type[HttpPostReporterType], opts: argparse.Namespace) -> HttpPostReporterType:
        if not opts.http_metrics_url:
            raise Exception('HttpPostReporter cannot be used without specifying a value for HTTP_METRICS_URL')
        parsed_url = urllib.parse.urlparse(opts.http_metrics_url)
        if parsed_url.scheme not in ('https', 'http') or not parsed_url.netloc:
            raise Exception('HTTP_METRICS_URL must be an absolute http(s) URL')
        if parsed_url.scheme == 'http' and not opts.http_metrics_allow_insecure:
            raise Exception('HTTP_METRICS_URL uses plain http; use https or pass --http-metrics-allow-insecure')
        if opts.http_metrics_headers is not None and not isinstance(opts.http_metrics_headers, dict):
            raise Exception('HTTP_METRICS_HEADERS must be a JSON object')
        template = None
        if opts.http_metrics_template:
            # Sandboxed, and strict so that references to nonexistent metric fields fail loudly. The template source
            # must still be treated as trusted deployment config.
            env = SandboxedEnvironment(autoescape=False, undefined=StrictUndefined)
            template = env.from_string(opts.http_metrics_template)
            # Fail fast at startup on template errors rather than on the first (background-thread) emit:
            from .metrics import Metrics
            template.render(metrics={name: 0 for name in Metrics.FIELD_NAMES})
        return cls(opts.http_metrics_url, template, opts.http_metrics_headers or {})

