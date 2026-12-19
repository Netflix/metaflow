# Copyright 2021 Amazon.com, Inc. or its affiliates. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License"). You
# may not use this file except in compliance with the License. A copy of
# the License is located at
#
# http://aws.amazon.com/apache2.0/
#
# or in the "license" file accompanying this file. This file is
# distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF
# ANY KIND, either express or implied. See the License for the specific
# language governing permissions and limitations under the License.
import contextlib
import copy
import logging
import re
import threading
from collections import namedtuple
from concurrent.futures import CancelledError, Future
from io import BytesIO

import awscrt.http
import awscrt.s3
import botocore.awsrequest
import botocore.session
from awscrt.auth import (
    AwsCredentials,
    AwsCredentialsProvider,
    AwsSigningAlgorithm,
    AwsSigningConfig,
)
from awscrt.io import (
    ClientBootstrap,
    ClientTlsContext,
    DefaultHostResolver,
    EventLoopGroup,
    TlsContextOptions,
)
from awscrt.s3 import S3Client, S3RequestTlsMode, S3RequestType
from botocore import UNSIGNED
from botocore.compat import urlsplit
from botocore.config import Config
from botocore.exceptions import InvalidConfigError, NoCredentialsError
from botocore.utils import (
    ArnParser,
    InvalidArnException,
    validate_region_name,
)

from s3transfer.compat import seekable
from s3transfer.constants import FULL_OBJECT_CHECKSUM_ARGS, MB
from s3transfer.exceptions import TransferNotDoneError
from s3transfer.futures import BaseTransferFuture, BaseTransferMeta
from s3transfer.manager import TransferManager
from s3transfer.utils import (
    CallArgs,
    OSUtils,
    create_nested_client,
    get_callbacks,
    is_s3express_bucket,
)

try:
    from botocore.context import get_context, start_as_current_context
except ImportError:
    from contextlib import nullcontext as start_as_current_context

    def get_context():
        return None


try:
    from botocore.useragent import register_feature_id
except ImportError:

    def register_feature_id(feature_id):
        pass


try:
    from botocore.credentials import invalidate_rejected_credentials
except ImportError:

    def invalidate_rejected_credentials(*args, **kwargs):
        return None


logger = logging.getLogger(__name__)

CRT_S3_PROCESS_LOCK = None

# The error CRT uses to fail a request when credential resolution
# raises an exception.
_CRT_CREDENTIALS_DELEGATE_FAILURE = (
    'AWS_AUTH_CREDENTIALS_PROVIDER_DELEGATE_FAILURE'
)


def _copy_exception(error):
    # Fall back to the original exception if it can't be copied.
    try:
        return copy.copy(error)
    except Exception:
        return error


def acquire_crt_s3_process_lock(name):
    # Currently, the CRT S3 client performs best when there is only one
    # instance of it running on a host. This lock allows an application to
    # signal across processes whether there is another process of the same
    # application using the CRT S3 client and prevent spawning more than one
    # CRT S3 clients running on the system for that application.
    #
    # NOTE: When acquiring the CRT process lock, the lock automatically is
    # released when the lock object is garbage collected. So, the CRT process
    # lock is set as a global so that it is not unintentionally garbage
    # collected/released if reference of the lock is lost.
    global CRT_S3_PROCESS_LOCK
    if CRT_S3_PROCESS_LOCK is None:
        crt_lock = awscrt.s3.CrossProcessLock(name)
        try:
            crt_lock.acquire()
        except RuntimeError:
            # If there is another process that is holding the lock, the CRT
            # returns a RuntimeError. We return None here to signal that our
            # current process was not able to acquire the lock.
            return None
        CRT_S3_PROCESS_LOCK = crt_lock
    return CRT_S3_PROCESS_LOCK


def create_s3_crt_client(
    region,
    crt_credentials_provider=None,
    num_threads=None,
    target_throughput=None,
    part_size=8 * MB,
    use_ssl=True,
    verify=None,
):
    """
    :type region: str
    :param region: The region used for signing

    :type crt_credentials_provider:
        Optional[awscrt.auth.AwsCredentialsProvider]
    :param crt_credentials_provider: CRT AWS credentials provider
        to use to sign requests. If not set, requests will not be signed.

    :type num_threads: Optional[int]
    :param num_threads: Number of worker threads generated. Default
        is the number of processors in the machine.

    :type target_throughput: Optional[int]
    :param target_throughput: Throughput target in bytes per second.
        By default, CRT will automatically attempt to choose a target
        throughput that matches the system's maximum network throughput.
        Currently, if CRT is unable to determine the maximum network
        throughput, a fallback target throughput of ``1_250_000_000`` bytes
        per second (which translates to 10 gigabits per second, or 1.16
        gibibytes per second) is used. To set a specific target
        throughput, set a value for this parameter.

    :type part_size: Optional[int]
    :param part_size: Size, in Bytes, of parts that files will be downloaded
        or uploaded in.

    :type use_ssl: boolean
    :param use_ssl: Whether or not to use SSL.  By default, SSL is used.
        Note that not all services support non-ssl connections.

    :type verify: Optional[boolean/string]
    :param verify: Whether or not to verify SSL certificates.
        By default SSL certificates are verified.  You can provide the
        following values:

        * False - do not validate SSL certificates.  SSL will still be
            used (unless use_ssl is False), but SSL certificates
            will not be verified.
        * path/to/cert/bundle.pem - A filename of the CA cert bundle to
            use. Specify this argument if you want to use a custom CA cert
            bundle instead of the default one on your system.
    """
    event_loop_group = EventLoopGroup(num_threads)
    host_resolver = DefaultHostResolver(event_loop_group)
    bootstrap = ClientBootstrap(event_loop_group, host_resolver)
    tls_connection_options = None

    tls_mode = (
        S3RequestTlsMode.ENABLED if use_ssl else S3RequestTlsMode.DISABLED
    )
    if verify is not None:
        if isinstance(verify, str) and not verify.strip():
            raise InvalidConfigError(
                error_msg=(
                    'Invalid CA bundle: the configured value (ca_bundle, '
                    'AWS_CA_BUNDLE, REQUESTS_CA_BUNDLE, or verify) resolved '
                    'to an empty or whitespace-only string. Provide a valid '
                    'path to a CA bundle file.'
                )
            )
        tls_ctx_options = TlsContextOptions()
        if verify:
            tls_ctx_options.override_default_trust_store_from_path(
                ca_filepath=verify
            )
        else:
            tls_ctx_options.verify_peer = False
        client_tls_option = ClientTlsContext(tls_ctx_options)
        tls_connection_options = client_tls_option.new_connection_options()
    target_gbps = _get_crt_throughput_target_gbps(
        provided_throughput_target_bytes=target_throughput
    )
    return S3Client(
        bootstrap=bootstrap,
        region=region,
        credential_provider=crt_credentials_provider,
        part_size=part_size,
        tls_mode=tls_mode,
        tls_connection_options=tls_connection_options,
        throughput_target_gbps=target_gbps,
        enable_s3express=True,
    )


def _get_crt_throughput_target_gbps(provided_throughput_target_bytes=None):
    if provided_throughput_target_bytes is None:
        target_gbps = awscrt.s3.get_recommended_throughput_target_gbps()
        logger.debug(
            'Recommended CRT throughput target in gbps: %s', target_gbps
        )
        if target_gbps is None:
            target_gbps = 10.0
    else:
        # NOTE: The GB constant in s3transfer is technically a gibibyte. The
        # GB constant is not used here because the CRT interprets gigabits
        # for networking as a base power of 10
        # (i.e. 1000 ** 3 instead of 1024 ** 3).
        target_gbps = provided_throughput_target_bytes * 8 / 1_000_000_000
    logger.debug('Using CRT throughput target in gbps: %s', target_gbps)
    return target_gbps


def _has_minimum_crt_version(minimum_version):
    crt_version_str = awscrt.__version__
    try:
        crt_version_ints = map(int, crt_version_str.split("."))
        crt_version_tuple = tuple(crt_version_ints)
    except (TypeError, ValueError):
        return False
    return crt_version_tuple >= minimum_version


def _create_region_signing_config(region):
    # aws-c-s3 fills in the fields left unset, such as the credentials and
    # the service name, with the client's credentials and S3 defaults.
    return AwsSigningConfig(
        algorithm=AwsSigningAlgorithm.V4,
        region=region,
        use_double_uri_encode=False,
        should_normalize_uri_path=False,
    )


class CRTS3RegionRedirectPolicy:
    """Decides whether and where a failed CRT transfer is retried.

    The region is read from the error by the request serializer. If the
    error doesn't name it, ``head_bucket_region`` is used to look it up.
    """

    def __init__(self, crt_request_serializer, head_bucket_region=None):
        self._crt_request_serializer = crt_request_serializer
        self._head_bucket_region = head_bucket_region
        # Lets transfers that fail at the same time share one region lookup,
        # which may be a HeadBucket request.
        self._redirect_lock = threading.Lock()

    def is_error_redirect_candidate(
        self,
        bucket,
        transfer_type,
        error,
        is_region_redirect,
        bytes_transferred,
        cancelled,
        is_replayable,
    ):
        """Return whether a failed request may be worth redirecting.

        This never makes a request, so it is safe to call on a CRT
        completion thread.
        """
        if is_region_redirect or cancelled:
            return False
        if not is_replayable:
            logger.debug(
                'Not redirecting transfer for bucket %s because its stream '
                'cannot be replayed.',
                bucket,
            )
            return False
        if bytes_transferred:
            # Replaying would duplicate bytes or double count progress.
            logger.debug(
                'Not redirecting transfer for bucket %s because it already '
                'transferred %s bytes.',
                bucket,
                bytes_transferred,
            )
            return False
        if ArnParser.is_arn(bucket) or is_s3express_bucket(bucket):
            return False
        # Parsing the error is the most expensive check, so it runs last.
        return self._crt_request_serializer.is_redirect_error(
            transfer_type, error
        )

    def get_retry_region(
        self, bucket, transfer_type, error, request_region=None
    ):
        """Return the region to retry a failed request in, or ``None``.

        A returned region is cached, so later transfers to the bucket use it
        too. This may make a HeadBucket request, so it must not be called on
        a CRT completion thread.

        :type request_region: Optional[str]
        :param request_region: The region the failed request was made in, or
            ``None`` if it used the configured region.
        """
        retry_region = self._get_cached_retry_region(bucket, request_region)
        if retry_region is not None:
            return retry_region
        with self._redirect_lock:
            # Another transfer may have found the region while this one waited.
            retry_region = self._get_cached_retry_region(
                bucket, request_region
            )
            if retry_region is not None:
                return retry_region
            return self._discover_bucket_region(
                bucket, transfer_type, error, request_region
            )

    def _get_cached_retry_region(self, bucket, request_region):
        cached_region = self._crt_request_serializer.get_cached_bucket_region(
            bucket
        )
        if cached_region is None or cached_region == request_region:
            # Retrying in the region that just failed would fail again.
            return None
        return cached_region

    def _discover_bucket_region(
        self, bucket, transfer_type, error, request_region=None
    ):
        try:
            new_region = self._crt_request_serializer.get_bucket_region(
                bucket, transfer_type, error
            )
            if new_region is None and self._head_bucket_region is not None:
                new_region = self._head_bucket_region(bucket)
        except Exception as redirect_error:
            logger.debug(
                'Unable to determine S3 redirect region.',
                exc_info=redirect_error,
            )
            return None
        if new_region is None:
            return None
        failed_region = (
            request_region
            or self._crt_request_serializer.get_configured_region()
        )
        if new_region == failed_region:
            logger.debug(
                'Not redirecting transfer for bucket %s because it was '
                'already made in region %s.',
                bucket,
                new_region,
            )
            return None
        logger.debug(
            'Redirecting CRT S3 transfer for bucket %s to region %s',
            bucket,
            new_region,
        )
        self._crt_request_serializer.cache_bucket_region(bucket, new_region)
        return new_region


class CRTTransferManager:
    ALLOWED_DOWNLOAD_ARGS = TransferManager.ALLOWED_DOWNLOAD_ARGS
    ALLOWED_UPLOAD_ARGS = TransferManager.ALLOWED_UPLOAD_ARGS
    ALLOWED_DELETE_ARGS = TransferManager.ALLOWED_DELETE_ARGS

    VALIDATE_SUPPORTED_BUCKET_VALUES = True

    _UNSUPPORTED_BUCKET_PATTERNS = TransferManager._UNSUPPORTED_BUCKET_PATTERNS

    def __init__(
        self,
        crt_s3_client,
        crt_request_serializer,
        osutil=None,
        config=None,
        crt_credentials_wrapper=None,
    ):
        """A transfer manager interface for Amazon S3 on CRT s3 client.

        A transfer to a bucket in another region is retried in the bucket's
        region, the way botocore follows S3 region redirects. This needs a
        serializer that supports redirects, such as
        ``BotocoreCRTRequestSerializer``.

        :type crt_s3_client: awscrt.s3.S3Client
        :param crt_s3_client: The CRT s3 client, handling all the
            HTTP requests and functions under then hood

        :type crt_request_serializer: s3transfer.crt.BaseCRTRequestSerializer
        :param crt_request_serializer: Serializer, generates unsigned crt HTTP
            request.

        :type osutil: s3transfer.utils.OSUtils
        :param osutil: OSUtils object to use for os-related behavior when
            using with transfer manager.

        :type config: s3transfer.manager.TransferConfig
        :param config: The transfer configuration to be used when
            making CRT S3 client requests.

        :type crt_credentials_wrapper: s3transfer.crt.BotocoreCRTCredentialsWrapper
        :param crt_credentials_wrapper: The wrapper ``crt_s3_client`` gets
            credentials from, so transfers can handle credential failures.
        """
        if osutil is None:
            self._osutil = OSUtils()
        self._crt_s3_client = crt_s3_client
        self._s3_args_creator = S3ClientArgsCreator(
            crt_request_serializer,
            self._osutil,
            config,
        )
        self._crt_request_serializer = crt_request_serializer
        self._crt_exception_translator = (
            crt_request_serializer.translate_crt_exception
        )
        self._region_redirect_policy = CRTS3RegionRedirectPolicy(
            crt_request_serializer,
            head_bucket_region=self._head_bucket_region,
        )
        self._crt_credentials_wrapper = crt_credentials_wrapper
        self._service_model = getattr(
            crt_request_serializer, 'service_model', None
        )
        self._future_coordinators = []
        self._semaphore = threading.Semaphore(128)  # not configurable
        # A counter to create unique id's for each transfer submitted.
        self._id_counter = 0

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, *args):
        cancel = False
        if exc_type:
            cancel = True
        self._shutdown(cancel)

    def download(
        self, bucket, key, fileobj, extra_args=None, subscribers=None
    ):
        if extra_args is None:
            extra_args = {}
        if subscribers is None:
            subscribers = {}
        self._validate_all_known_args(extra_args, self.ALLOWED_DOWNLOAD_ARGS)
        self._validate_if_bucket_supported(bucket)
        callargs = CallArgs(
            bucket=bucket,
            key=key,
            fileobj=fileobj,
            extra_args=extra_args,
            subscribers=subscribers,
        )
        return self._submit_transfer("get_object", callargs)

    def upload(self, fileobj, bucket, key, extra_args=None, subscribers=None):
        if extra_args is None:
            extra_args = {}
        if subscribers is None:
            subscribers = {}
        self._validate_all_known_args(extra_args, self.ALLOWED_UPLOAD_ARGS)
        self._validate_if_bucket_supported(bucket)
        self._validate_checksum_algorithm_supported(extra_args)
        callargs = CallArgs(
            bucket=bucket,
            key=key,
            fileobj=fileobj,
            extra_args=extra_args,
            subscribers=subscribers,
        )
        return self._submit_transfer("put_object", callargs)

    def delete(self, bucket, key, extra_args=None, subscribers=None):
        if extra_args is None:
            extra_args = {}
        if subscribers is None:
            subscribers = {}
        self._validate_all_known_args(extra_args, self.ALLOWED_DELETE_ARGS)
        self._validate_if_bucket_supported(bucket)
        callargs = CallArgs(
            bucket=bucket,
            key=key,
            extra_args=extra_args,
            subscribers=subscribers,
        )
        return self._submit_transfer("delete_object", callargs)

    def shutdown(self, cancel=False):
        self._shutdown(cancel)

    def _validate_if_bucket_supported(self, bucket):
        # s3 high level operations don't support some resources
        # (eg. S3 Object Lambda) only direct API calls are available
        # for such resources
        if self.VALIDATE_SUPPORTED_BUCKET_VALUES:
            for resource, pattern in self._UNSUPPORTED_BUCKET_PATTERNS.items():
                match = pattern.match(bucket)
                if match:
                    raise ValueError(
                        f'TransferManager methods do not support {resource} '
                        'resource. Use direct client calls instead.'
                    )

    def _validate_all_known_args(self, actual, allowed):
        for kwarg in actual:
            if kwarg not in allowed:
                raise ValueError(
                    f"Invalid extra_args key '{kwarg}', "
                    f"must be one of: {', '.join(allowed)}"
                )

    def _validate_checksum_algorithm_supported(self, extra_args):
        checksum_algorithm = extra_args.get('ChecksumAlgorithm')
        if checksum_algorithm is None:
            return
        supported_algorithms = list(awscrt.s3.S3ChecksumAlgorithm.__members__)
        if checksum_algorithm.upper() not in supported_algorithms:
            raise ValueError(
                f'ChecksumAlgorithm: {checksum_algorithm} not supported. '
                f'Supported algorithms are: {supported_algorithms}'
            )

    def _cancel_transfers(self):
        for coordinator in self._future_coordinators:
            if not coordinator.done():
                coordinator.cancel()

    def _finish_transfers(self):
        for coordinator in self._future_coordinators:
            coordinator.result()

    def _wait_transfers_done(self):
        for coordinator in self._future_coordinators:
            coordinator.wait_until_on_done_callbacks_complete()

    def _shutdown(self, cancel=False):
        if cancel:
            self._cancel_transfers()
        try:
            self._finish_transfers()

        except KeyboardInterrupt:
            self._cancel_transfers()
        except Exception:
            pass
        finally:
            self._wait_transfers_done()

    def _release_semaphore(self, **kwargs):
        self._semaphore.release()

    def _head_bucket_region(self, bucket):
        # Sent on the transfer's CRT client so it's signed with the same
        # credentials. S3 includes x-amz-bucket-region even on an error.
        request = self._crt_request_serializer.serialize_head_bucket_request(
            bucket
        )
        if request is None:
            return None
        response_headers = {}

        def on_headers(status_code, headers, **kwargs):
            response_headers.update(headers)

        s3_request = self._crt_s3_client.make_request(
            type=S3RequestType.DEFAULT,
            operation_name='HeadBucket',
            request=request,
            on_headers=on_headers,
        )
        try:
            s3_request.finished_future.result()
        except awscrt.s3.S3ResponseError as e:
            response_headers.update(e.headers or [])
        region = next(
            (
                value
                for name, value in response_headers.items()
                if name.lower() == 'x-amz-bucket-region'
            ),
            None,
        )
        validate_region_name(region)
        return region

    def _submit_transfer(self, request_type, call_args):
        on_done_after_calls = [self._release_semaphore]
        coordinator = CRTTransferCoordinator(
            transfer_id=self._id_counter,
            exception_translator=self._crt_exception_translator,
            credentials_wrapper=self._crt_credentials_wrapper,
            service_model=self._service_model,
            # S3 Express uses its own session credentials, which are out of
            # scope for invalidation.
            allow_invalidation=not is_s3express_bucket(call_args.bucket),
        )
        components = {
            'meta': CRTTransferMeta(self._id_counter, call_args),
            'coordinator': coordinator,
        }
        future = CRTTransferFuture(**components)
        afterdone = AfterDoneHandler(coordinator)
        on_done_after_calls.append(afterdone)
        # Serializing can rewrite an ARN in call_args, so keep the bucket the
        # caller passed for redirect decisions and the region cache.
        bucket = call_args.bucket
        # A redirected upload resends its stream from where it started.
        is_replayable = True
        upload_stream_position = None
        if request_type == 'put_object' and not isinstance(
            call_args.fileobj, str
        ):
            try:
                is_replayable = seekable(call_args.fileobj)
                if is_replayable:
                    upload_stream_position = call_args.fileobj.tell()
            except (AttributeError, OSError, ValueError):
                is_replayable = False

        try:
            self._semaphore.acquire()
            on_queued = self._s3_args_creator.get_crt_callback(
                future, 'queued'
            )
            on_queued()

            def create_request(is_region_redirect):
                if is_region_redirect and upload_stream_position is not None:
                    call_args.fileobj.seek(upload_stream_position)
                with self._crt_request_serializer.bucket_region(
                    bucket
                ) as region:
                    crt_callargs = self._s3_args_creator.get_make_request_args(
                        request_type,
                        call_args,
                        coordinator,
                        future,
                        on_done_after_calls,
                    )
                if region is not None and 'signing_config' not in crt_callargs:
                    # The request is built for the bucket's region, so it
                    # must be signed for it too. The client's region is only
                    # its default signing region.
                    crt_callargs['signing_config'] = (
                        _create_region_signing_config(region)
                    )
                return crt_callargs, region

            coordinator.submit(
                self._crt_s3_client,
                create_request,
                self._region_redirect_policy,
                bucket,
                request_type,
                is_replayable=is_replayable,
            )
        except Exception as e:
            coordinator.set_exception(e, True)
            on_done = self._s3_args_creator.get_crt_callback(
                future, 'done', after_subscribers=on_done_after_calls
            )
            coordinator.complete(e)
            on_done(error=e)
        self._future_coordinators.append(coordinator)

        self._id_counter += 1
        return future


class CRTTransferMeta(BaseTransferMeta):
    """Holds metadata about the CRTTransferFuture"""

    def __init__(self, transfer_id=None, call_args=None):
        self._transfer_id = transfer_id
        self._call_args = call_args
        self._user_context = {}

    @property
    def call_args(self):
        return self._call_args

    @property
    def transfer_id(self):
        return self._transfer_id

    @property
    def user_context(self):
        return self._user_context


class CRTTransferFuture(BaseTransferFuture):
    def __init__(self, meta=None, coordinator=None):
        """The future associated to a submitted transfer request via CRT S3 client

        :type meta: s3transfer.crt.CRTTransferMeta
        :param meta: The metadata associated to the transfer future.

        :type coordinator: s3transfer.crt.CRTTransferCoordinator
        :param coordinator: The coordinator associated to the transfer future.
        """
        self._meta = meta
        if meta is None:
            self._meta = CRTTransferMeta()
        self._coordinator = coordinator

    @property
    def meta(self):
        return self._meta

    def done(self):
        return self._coordinator.done()

    def result(self, timeout=None):
        self._coordinator.result(timeout)

    def cancel(self):
        self._coordinator.cancel()

    def set_exception(self, exception):
        """Sets the exception on the future."""
        if not self.done():
            raise TransferNotDoneError(
                'set_exception can only be called once the transfer is '
                'complete.'
            )
        self._coordinator.set_exception(exception, override=True)


class BaseCRTRequestSerializer:
    def serialize_http_request(self, transfer_type, future):
        """Serialize CRT HTTP requests.

        :type transfer_type: string
        :param transfer_type: the type of transfer made,
            e.g 'put_object', 'get_object', 'delete_object'

        :type future: s3transfer.crt.CRTTransferFuture

        :rtype: awscrt.http.HttpRequest
        :returns: An unsigned HTTP request to be used for the CRT S3 client
        """
        raise NotImplementedError('serialize_http_request()')

    def translate_crt_exception(self, exception):
        raise NotImplementedError('translate_crt_exception()')

    # Serializers that don't override the methods below never redirect, so
    # their transfers stay in the configured region.

    def get_cached_bucket_region(self, bucket):
        """Return the region already found for a bucket, if any."""
        return None

    def cache_bucket_region(self, bucket, region):
        """Remember the region a bucket was found in."""

    @contextlib.contextmanager
    def bucket_region(self, bucket):
        """Serialize requests for a bucket in its cached region.

        Yields the region requests are built for, or ``None`` for the
        configured region.
        """
        yield None

    def is_redirect_error(self, transfer_type, error):
        """Return whether a failed request reports a region redirect."""
        return False

    def get_bucket_region(self, bucket, transfer_type, error):
        """Return the region a failed request should be retried in, if any."""
        return None

    def serialize_head_bucket_request(self, bucket):
        """Serialize a HeadBucket request for finding a bucket's region.

        Returns ``None`` if this serializer can't, in which case a region
        missing from a redirect error isn't looked up.
        """
        return None

    def get_configured_region(self):
        """Return the region requests are serialized for by default."""
        return None


class BotocoreCRTRequestSerializer(BaseCRTRequestSerializer):
    def __init__(self, session, client_kwargs=None):
        """Serialize CRT HTTP request using botocore logic
        It also takes into account configuration from both the session
        and any keyword arguments that could be passed to
        `Session.create_client()` when serializing the request.

        :type session: botocore.session.Session

        :type client_kwargs: Optional[Dict[str, str]])
        :param client_kwargs: The kwargs for the botocore
            s3 client initialization.
        """
        self._session = session
        if client_kwargs is None:
            client_kwargs = {}
        client_kwargs = client_kwargs.copy()
        self._resolve_client_config(session, client_kwargs)
        self._client = create_nested_client(session, **client_kwargs)
        self._region_cache = {}
        self._region_cache_lock = threading.Lock()
        # Region requests on this thread are being built for. It's per
        # thread so a region cached by another thread can't change a
        # request mid-build, leaving its URL and signature in different
        # regions.
        self._region_override = threading.local()
        self._client.meta.events.register(
            'request-created.s3.*', self._capture_http_request
        )
        self._client.meta.events.register(
            'after-call.s3.*', self._change_response_to_serialized_http_request
        )
        self._client.meta.events.register(
            'before-send.s3.*', self._make_fake_http_response
        )
        self._client.meta.events.register(
            'before-call.s3.*', self._remove_checksum_context
        )
        self._client.meta.events.register(
            'before-endpoint-resolution.s3', self._apply_region_override
        )

    def _resolve_client_config(self, session, client_kwargs):
        user_provided_config = None
        if session.get_default_client_config():
            user_provided_config = session.get_default_client_config()
        if 'config' in client_kwargs:
            user_provided_config = client_kwargs['config']

        client_config = Config(signature_version=UNSIGNED)
        if user_provided_config:
            client_config = user_provided_config.merge(client_config)
        client_kwargs['config'] = client_config
        client_kwargs["service_name"] = "s3"

    def _crt_request_from_aws_request(self, aws_request):
        url_parts = urlsplit(aws_request.url)
        crt_path = url_parts.path
        if url_parts.query:
            crt_path = f'{crt_path}?{url_parts.query}'
        headers_list = []
        for name, value in aws_request.headers.items():
            if isinstance(value, str):
                headers_list.append((name, value))
            else:
                headers_list.append((name, str(value, 'utf-8')))

        crt_headers = awscrt.http.HttpHeaders(headers_list)

        crt_request = awscrt.http.HttpRequest(
            method=aws_request.method,
            path=crt_path,
            headers=crt_headers,
            body_stream=aws_request.body,
        )
        return crt_request

    def _convert_to_crt_http_request(self, botocore_http_request):
        # Logic that does CRTUtils.crt_request_from_aws_request
        crt_request = self._crt_request_from_aws_request(botocore_http_request)
        if crt_request.headers.get("host") is None:
            # If host is not set, set it for the request before using CRT s3
            url_parts = urlsplit(botocore_http_request.url)
            crt_request.headers.set("host", url_parts.netloc)
        if crt_request.headers.get('Content-MD5') is not None:
            crt_request.headers.remove("Content-MD5")

        # In general, the CRT S3 client expects a content length header. It
        # only expects a missing content length header if the body is not
        # seekable. However, botocore does not set the content length header
        # for GetObject API requests and so we set the content length to zero
        # to meet the CRT S3 client's expectation that the content length
        # header is set even if there is no body.
        if crt_request.headers.get('Content-Length') is None:
            if botocore_http_request.body is None:
                crt_request.headers.add('Content-Length', "0")

        # Botocore sets the Transfer-Encoding header when it cannot determine
        # the content length of the request body (e.g. it's not seekable).
        # However, CRT does not support this header, but it supports
        # non-seekable bodies. So we remove this header to not cause issues
        # in the downstream CRT S3 request.
        if crt_request.headers.get('Transfer-Encoding') is not None:
            crt_request.headers.remove('Transfer-Encoding')

        return crt_request

    def _capture_http_request(self, request, **kwargs):
        request.context['http_request'] = request

    def _change_response_to_serialized_http_request(
        self, context, parsed, **kwargs
    ):
        request = context['http_request']
        parsed['HTTPRequest'] = request.prepare()

    def _make_fake_http_response(self, request, **kwargs):
        return botocore.awsrequest.AWSResponse(
            None,
            200,
            {},
            FakeRawResponse(b""),
        )

    def _get_botocore_http_request(self, client_method, call_args):
        return getattr(self._client, client_method)(
            Bucket=call_args.bucket, Key=call_args.key, **call_args.extra_args
        )['HTTPRequest']

    def serialize_http_request(self, transfer_type, future):
        botocore_http_request = self._get_botocore_http_request(
            transfer_type, future.meta.call_args
        )
        crt_request = self._convert_to_crt_http_request(botocore_http_request)
        return crt_request

    @property
    def service_model(self):
        return self._client.meta.service_model

    def translate_crt_exception(self, exception):
        if isinstance(exception, awscrt.s3.S3ResponseError):
            return self._translate_crt_s3_response_error(exception)
        else:
            return None

    def _translate_crt_s3_response_error(self, s3_response_error):
        status_code = s3_response_error.status_code
        if status_code < 301:
            # Botocore's exception parsing only
            # runs on status codes >= 301
            return None

        headers = {k: v for k, v in s3_response_error.headers}
        operation_name = s3_response_error.operation_name
        if operation_name is not None:
            service_model = self._client.meta.service_model
            shape = service_model.operation_model(operation_name).output_shape
        else:
            shape = None

        response_dict = {
            'headers': botocore.awsrequest.HeadersDict(headers),
            'status_code': status_code,
            'body': s3_response_error.body,
        }
        parsed_response = self._client._response_parser.parse(
            response_dict, shape=shape
        )

        error_code = parsed_response.get("Error", {}).get("Code")
        error_class = self._client.exceptions.from_code(error_code)
        return error_class(parsed_response, operation_name=operation_name)

    def _remove_checksum_context(self, params, **kwargs):
        request_context = params.get("context", {})
        if "checksum" in request_context:
            del request_context["checksum"]

    def get_cached_bucket_region(self, bucket):
        with self._region_cache_lock:
            return self._region_cache.get(bucket)

    def cache_bucket_region(self, bucket, region):
        with self._region_cache_lock:
            self._region_cache[bucket] = region

    def get_configured_region(self):
        return self._client.meta.region_name

    @contextlib.contextmanager
    def bucket_region(self, bucket):
        region = self.get_cached_bucket_region(bucket)
        if region == self.get_configured_region():
            # Requests in the configured region need no signing override.
            region = None
        previous = getattr(self._region_override, 'value', None)
        override = None
        if region is not None:
            override = (bucket, region)
        self._region_override.value = override
        try:
            yield region
        finally:
            self._region_override.value = previous

    def _apply_region_override(self, builtins, params, **kwargs):
        # Same as botocore's S3RegionRedirectorv2.redirect_from_cache, but
        # only for the region bucket_region() yielded on this thread.
        override = getattr(self._region_override, 'value', None)
        if override is None:
            return
        bucket, region = override
        if params.get('Bucket') == bucket:
            builtins['AWS::Region'] = region
            register_feature_id('S3_REGION_REDIRECT')

    def is_redirect_error(self, transfer_type, error):
        """Return whether a CRT error says the bucket is in another region.

        This parses the error but never makes a request, so it is safe to
        call on a CRT completion thread.
        """
        redirect_args = self._get_redirect_args(transfer_type, error)
        if redirect_args is None:
            return False
        return _is_region_redirect_response(*redirect_args)

    def get_bucket_region(self, bucket, transfer_type, error):
        """Return the region a CRT redirect error points a bucket to.

        Returns ``None`` if the error doesn't name the region.
        """
        if ArnParser.is_arn(bucket):
            return None
        redirect_args = self._get_redirect_args(transfer_type, error)
        if redirect_args is None:
            return None
        if not _is_region_redirect_response(*redirect_args):
            return None
        _, parsed_response, _ = redirect_args
        return self._find_bucket_region(bucket, parsed_response)

    def _get_redirect_args(self, transfer_type, error):
        if not isinstance(error, awscrt.s3.S3ResponseError):
            return None
        translated_error = self._translate_crt_s3_response_error(error)
        if translated_error is None:
            return None
        operation_name = (
            translated_error.operation_name
            or self._client.meta.method_to_api_mapping[transfer_type]
        )
        return error.status_code, translated_error.response, operation_name

    def _find_bucket_region(self, bucket, parsed_response):
        # Same lookup order as botocore's S3RegionRedirectorv2.
        headers = parsed_response.get('ResponseMetadata', {}).get(
            'HTTPHeaders', {}
        )
        region = headers.get('x-amz-bucket-region')
        if region is None:
            region = parsed_response.get('Error', {}).get('Region')
        validate_region_name(region)
        return region

    def serialize_head_bucket_request(self, bucket):
        botocore_http_request = self._client.head_bucket(Bucket=bucket)[
            'HTTPRequest'
        ]
        return self._convert_to_crt_http_request(botocore_http_request)


def _is_region_redirect_response(status_code, parsed_response, operation_name):
    # Same checks as botocore's S3RegionRedirectorv2.redirect_from_error.
    error = parsed_response.get('Error', {})
    error_code = error.get('Code')
    headers = parsed_response.get('ResponseMetadata', {}).get(
        'HTTPHeaders', {}
    )
    # A Head* request signed for the wrong region gets a 400 with no body.
    is_special_head_object = (
        error_code in ('301', '400') and operation_name == 'HeadObject'
    )
    is_special_head_bucket = (
        error_code in ('301', '400')
        and operation_name == 'HeadBucket'
        and 'x-amz-bucket-region' in headers
    )
    is_wrong_signing_region = (
        error_code == 'AuthorizationHeaderMalformed' and 'Region' in error
    )
    is_redirect_status = status_code in (301, 302, 307)
    is_permanent_redirect = error_code == 'PermanentRedirect'
    is_opt_in_region_redirect = (
        error_code == 'IllegalLocationConstraintException'
        and operation_name != 'CreateBucket'
    )
    return any(
        [
            is_special_head_object,
            is_special_head_bucket,
            is_wrong_signing_region,
            is_redirect_status,
            is_permanent_redirect,
            is_opt_in_region_redirect,
        ]
    )


class FakeRawResponse(BytesIO):
    def stream(self, amt=1024, decode_content=None):
        while True:
            chunk = self.read(amt)
            if not chunk:
                break
            yield chunk


class BotocoreCRTCredentialsWrapper:
    def __init__(self, resolved_botocore_credentials):
        self._resolved_credentials = resolved_botocore_credentials
        self._lock = threading.Lock()
        # Calls are numbered in the order they finish, so a transfer can tell
        # which results came after it started.
        self._sequence = 0
        # The last access key returned, and the number of the call that
        # first returned it.
        self._access_key = None
        self._access_key_sequence = None
        # (sequence, exception) for the last call that raised.
        self._last_error = None

    def __call__(self):
        try:
            credentials = self._get_credentials().get_frozen_credentials()
        except Exception as e:
            # The CRT fails the request with
            # AWS_AUTH_CREDENTIALS_PROVIDER_DELEGATE_FAILURE instead of
            # propagating the original exception. Save a copy so the transfer
            # can raise it without retaining the original traceback.
            error = _copy_exception(e)
            with self._lock:
                self._sequence += 1
                self._last_error = (self._sequence, error)
            raise
        with self._lock:
            self._sequence += 1
            if credentials.access_key != self._access_key:
                # The first key is the only one ever used, so it counts from
                # the start.
                self._access_key_sequence = (
                    0 if self._access_key is None else self._sequence
                )
                self._access_key = credentials.access_key
        return AwsCredentials(
            credentials.access_key, credentials.secret_key, credentials.token
        )

    @property
    def credentials(self):
        return self._resolved_credentials

    def current_sequence(self):
        with self._lock:
            return self._sequence

    def error_since(self, sequence):
        with self._lock:
            if self._last_error is not None and self._last_error[0] > sequence:
                return self._last_error[1]
        return None

    def access_key_since(self, sequence):
        # The CRT doesn't report which credentials signed a request, so the
        # key is only known if it didn't change after the given sequence.
        with self._lock:
            if (
                self._access_key is not None
                and self._access_key_sequence <= sequence
            ):
                return self._access_key
        return None

    def to_crt_credentials_provider(self):
        return AwsCredentialsProvider.new_delegate(self)

    def _get_credentials(self):
        if self._resolved_credentials is None:
            raise NoCredentialsError()
        return self._resolved_credentials


class CRTTransferCoordinator:
    """A helper class for managing CRTTransferFuture

    One transfer can make two CRT requests if it follows a bucket region
    redirect. The coordinator's completion future covers both.
    """

    def __init__(
        self,
        transfer_id=None,
        s3_request=None,
        exception_translator=None,
        completion_future=None,
        credentials_wrapper=None,
        service_model=None,
        allow_invalidation=True,
    ):
        self.transfer_id = transfer_id
        self._exception_translator = exception_translator
        self._credentials_wrapper = credentials_wrapper
        self._service_model = service_model
        self._allow_invalidation = allow_invalidation
        self._credentials_sequence = None
        if credentials_wrapper is not None:
            self._credentials_sequence = credentials_wrapper.current_sequence()
        self._s3_request = s3_request
        self._lock = threading.Lock()
        self._exception = None
        self._completion_future = completion_future or Future()
        self._completion_started = False
        self._done_event = threading.Event()
        self._cancelled = False
        self._redirect_retry_started = False
        self._crt_s3_client = None
        self._request_factory = None
        self._region_redirect_policy = None
        self._bucket = None
        self._transfer_type = None
        self._is_replayable = True
        self._context = None

    @property
    def s3_request(self):
        return self._s3_request

    @property
    def cancelled(self):
        with self._lock:
            return self._cancelled

    def set_done_callbacks_complete(self):
        self._done_event.set()

    def wait_until_on_done_callbacks_complete(self, timeout=None):
        self._done_event.wait(timeout)

    def set_exception(self, exception, override=False):
        with self._lock:
            if not self.done() or override:
                self._exception = exception

    def cancel(self):
        with self._lock:
            self._cancelled = True
            s3_request = self._s3_request
        if s3_request:
            s3_request.cancel()

    def result(self, timeout=None):
        if self._exception:
            raise self._exception
        try:
            self._completion_future.result(timeout)
        except KeyboardInterrupt:
            self.cancel()
            self._completion_future.result(timeout)
            raise
        except Exception as e:
            self.handle_exception(e)
        finally:
            if self._s3_request:
                self._s3_request = None

    def handle_exception(self, exc):
        credentials_error = self._get_credentials_error(exc)
        if credentials_error is not None:
            # Concurrent transfers can share the saved exception. Copy it
            # before raising to avoid modifying its traceback and cause.
            raise _copy_exception(credentials_error) from exc
        translated_exc = None
        if self._exception_translator:
            try:
                translated_exc = self._exception_translator(exc)
            except Exception as e:
                # Bail out if we hit an issue translating
                # and raise the original error.
                logger.debug("Unable to translate exception.", exc_info=e)
                pass
        if translated_exc is not None:
            self._invalidate_on_auth_error(translated_exc)
            raise translated_exc from exc
        else:
            raise exc

    def _get_credentials_error(self, exc):
        # Raise the error botocore raised instead of the CRT's generic error.
        if self._credentials_wrapper is None:
            return None
        if getattr(exc, 'name', None) != _CRT_CREDENTIALS_DELEGATE_FAILURE:
            return None
        return self._credentials_wrapper.error_since(
            self._credentials_sequence
        )

    def _invalidate_on_auth_error(self, translated_exc):
        if self._credentials_wrapper is None or not self._allow_invalidation:
            return
        # Invalidation is best effort and must not change the error the
        # caller sees.
        try:
            credentials = self._credentials_wrapper.credentials
            error_code = translated_exc.response.get('Error', {}).get('Code')
            operation_model = None
            # The CRT doesn't always know which operation a response was for.
            if (
                self._service_model is not None
                and translated_exc.operation_name
            ):
                operation_model = self._service_model.operation_model(
                    translated_exc.operation_name
                )
            invalidate_rejected_credentials(
                credentials,
                error_code,
                operation_model,
                self._credentials_wrapper.access_key_since(
                    self._credentials_sequence
                ),
            )
        except Exception:
            logger.debug(
                "Failed to invalidate credentials rejected by S3.",
                exc_info=True,
            )

    def done(self):
        return self._completion_future.done()

    def submit(
        self,
        crt_s3_client,
        request_factory,
        region_redirect_policy,
        bucket,
        transfer_type,
        is_replayable=True,
    ):
        """Make the transfer's CRT request.

        :type crt_s3_client: awscrt.s3.S3Client
        :param crt_s3_client: The client every request is made on. A
            redirected request is signed for the bucket's region instead
            of using another client.

        :type request_factory: Callable
        :param request_factory: Called with ``is_region_redirect`` and returns
            the ``make_request`` kwargs and the region the request was built
            for (``None`` for the configured region).

        :type region_redirect_policy:
            Optional[s3transfer.crt.CRTS3RegionRedirectPolicy]
        :param region_redirect_policy: Decides whether a failed request is
            retried in the bucket's region. If ``None``, it never is.
        """
        self._crt_s3_client = crt_s3_client
        self._request_factory = request_factory
        self._region_redirect_policy = region_redirect_policy
        self._bucket = bucket
        self._transfer_type = transfer_type
        self._is_replayable = is_replayable
        # A redirect runs on its own thread, which doesn't inherit
        # botocore's context, such as the user agent feature IDs.
        self._context = get_context()
        self._start_request(is_region_redirect=False)

    def _start_request(self, is_region_redirect):
        with self._lock:
            if self._cancelled:
                raise CancelledError()
            if is_region_redirect:
                self._redirect_retry_started = True
        crt_callargs, request_region = self._request_factory(
            is_region_redirect
        )
        on_done = crt_callargs['on_done']
        on_progress = crt_callargs['on_progress']
        bytes_transferred = 0

        def track_progress(transferred):
            nonlocal bytes_transferred
            bytes_transferred += transferred
            on_progress(transferred)

        def finish(error, kwargs):
            try:
                on_done(error=error, **kwargs)
            finally:
                # Normally completed from on_done by
                # complete_from_done_callback, after the rename.
                self.complete(error)

        def redirect_and_finish(error, kwargs):
            # Every path must complete the transfer, or result() blocks
            # forever.
            try:
                new_region = self._region_redirect_policy.get_retry_region(
                    self._bucket,
                    self._transfer_type,
                    error,
                    request_region,
                )
                if new_region is not None:
                    try:
                        self._start_request(is_region_redirect=True)
                        return
                    except Exception as retry_error:
                        retry_error.__cause__ = error
                        error = retry_error
                        self.set_exception(retry_error, True)
            except Exception as redirect_error:
                logger.debug(
                    'Unable to determine whether to redirect transfer for '
                    'bucket %s.',
                    self._bucket,
                    exc_info=redirect_error,
                )
            finish(error, kwargs)

        def request_done(error=None, **kwargs):
            if error is not None and self._can_redirect(
                error, is_region_redirect, bytes_transferred
            ):
                # This runs on a CRT completion thread. Finding the region
                # and building the retry can block, which would stall every
                # transfer sharing the event loop.
                if self._dispatch_redirect(redirect_and_finish, error, kwargs):
                    return
            finish(error, kwargs)

        crt_callargs['on_done'] = request_done
        crt_callargs['on_progress'] = track_progress
        s3_request = self._crt_s3_client.make_request(**crt_callargs)
        self.set_s3_request(s3_request, is_region_redirect=is_region_redirect)

    def _can_redirect(self, error, is_region_redirect, bytes_transferred):
        if self._region_redirect_policy is None:
            return False
        try:
            return self._region_redirect_policy.is_error_redirect_candidate(
                bucket=self._bucket,
                transfer_type=self._transfer_type,
                error=error,
                is_region_redirect=is_region_redirect,
                bytes_transferred=bytes_transferred,
                cancelled=self.cancelled,
                is_replayable=self._is_replayable,
            )
        except Exception as redirect_error:
            logger.debug(
                'Unable to determine whether transfer for bucket %s can be '
                'redirected.',
                self._bucket,
                exc_info=redirect_error,
            )
            return False

    def _dispatch_redirect(self, fn, *args):
        """Run a region redirect off the CRT completion thread.

        Returns whether it started.
        """

        def run():
            with start_as_current_context(self._context):
                fn(*args)

        try:
            threading.Thread(target=run, name='crt-s3-region-redirect').start()
        except RuntimeError as thread_error:
            # Running it inline could deadlock this CRT thread.
            logger.debug(
                'Unable to start S3 region redirect, not redirecting.',
                exc_info=thread_error,
            )
            return False
        return True

    def set_s3_request(self, s3_request, is_region_redirect=False):
        """Make a CRT request the one the transfer acts on."""
        with self._lock:
            if not is_region_redirect and self._redirect_retry_started:
                # The original request failed and started its retry before
                # make_request() returned, so the retry stays active.
                return
            if is_region_redirect:
                self._redirect_retry_started = True
            self._s3_request = s3_request
            cancelled = self._cancelled
        if cancelled:
            s3_request.cancel()

    def complete_from_done_callback(self, error=None, **kwargs):
        """Complete the transfer from a done callback.

        Runs after the download rename and before the subscribers, so a
        rename failure is what ``result()`` reports, and subscribers that
        call ``result()`` don't block.
        """
        if error is None:
            error = self._exception
        self.complete(error)

    def complete(self, error=None):
        """Complete the transfer after its last CRT request finishes."""
        with self._lock:
            if self._completion_started or self._completion_future.done():
                return
            self._completion_started = True
            completion_future = self._completion_future
            # No more requests will be made. The request factory holds the
            # call args, including an upload's stream, and the manager keeps
            # every coordinator until it shuts down.
            self._request_factory = None
        if error is None:
            completion_future.set_result(None)
        else:
            completion_future.set_exception(error)


CRTConfigParameter = namedtuple('CRTConfigParameter', ['name', 'min_version'])


class S3ClientArgsCreator:
    _DOWNLOAD_TEMP_FILENAME = '_crt_download_temp_filename'

    _CRT_ARG_TO_CONFIG_PARAM = {
        'max_active_connections_override': CRTConfigParameter(
            'max_request_concurrency', (0, 29, 0)
        ),
    }

    def __init__(self, crt_request_serializer, os_utils, config=None):
        self._request_serializer = crt_request_serializer
        self._os_utils = os_utils
        self._config = config

    def _get_crt_transfer_config_options(self, request_type):
        crt_config = {
            'part_size': self._config.multipart_chunksize,
            'max_active_connections_override': self._config.max_request_concurrency,
        }

        if (
            self._config.get_deep_attr('multipart_chunksize')
            is self._config.UNSET_DEFAULT
        ):
            # Let CRT dynamically calculate part size.
            crt_config['part_size'] = None
        if (
            self._config.get_deep_attr('max_request_concurrency')
            is self._config.UNSET_DEFAULT
        ):
            crt_config['max_active_connections_override'] = None

        if hasattr(self, f'_get_crt_options_{request_type}'):
            crt_config.update(
                getattr(self, f'_get_crt_options_{request_type}')()
            )
        self._remove_param_if_not_min_crt_version(crt_config)
        return crt_config

    def _get_crt_options_put_object(self):
        return {'multipart_upload_threshold': self._config.multipart_threshold}

    def _remove_param_if_not_min_crt_version(self, crt_config):
        to_remove = []
        for request_arg in crt_config:
            if request_arg not in self._CRT_ARG_TO_CONFIG_PARAM:
                continue
            param = self._CRT_ARG_TO_CONFIG_PARAM[request_arg]
            if _has_minimum_crt_version(param.min_version):
                continue
            # Only log the warning if user attempted to explicitly
            # use the transfer config parameter.
            if (
                self._config.get_deep_attr(param.name)
                is not self._config.UNSET_DEFAULT
            ):
                min_ver_str = '.'.join(str(i) for i in param.min_version)
                logger.warning(
                    f'Transfer config parameter {param.name} '
                    f'requires minimum CRT version: {min_ver_str}. '
                    f'{param.name} will not be used in the request.'
                )
            to_remove.append(request_arg)
        for request_arg in to_remove:
            del crt_config[request_arg]

    def get_make_request_args(
        self, request_type, call_args, coordinator, future, on_done_after_calls
    ):
        request_args_handler = getattr(
            self,
            f'_get_make_request_args_{request_type}',
            self._default_get_make_request_args,
        )
        return request_args_handler(
            request_type=request_type,
            call_args=call_args,
            coordinator=coordinator,
            future=future,
            on_done_before_calls=[],
            on_done_after_calls=on_done_after_calls,
        )

    def get_crt_callback(
        self,
        future,
        callback_type,
        before_subscribers=None,
        after_subscribers=None,
    ):
        def invoke_all_callbacks(*args, **kwargs):
            callbacks_list = []
            if before_subscribers is not None:
                callbacks_list += before_subscribers
            callbacks_list += get_callbacks(future, callback_type)
            if after_subscribers is not None:
                callbacks_list += after_subscribers
            for callback in callbacks_list:
                # The get_callbacks helper will set the first augment
                # by keyword, the other augments need to be set by keyword
                # as well
                if callback_type == "progress":
                    callback(bytes_transferred=args[0])
                else:
                    callback(*args, **kwargs)

        return invoke_all_callbacks

    def _get_make_request_args_put_object(
        self,
        request_type,
        call_args,
        coordinator,
        future,
        on_done_before_calls,
        on_done_after_calls,
    ):
        send_filepath = None
        if isinstance(call_args.fileobj, str):
            send_filepath = call_args.fileobj
            data_len = self._os_utils.get_file_size(send_filepath)
            call_args.extra_args["ContentLength"] = data_len
        else:
            call_args.extra_args["Body"] = call_args.fileobj

        checksum_config = None
        provided_checksum_algorithm = None
        if not any(
            checksum_arg in call_args.extra_args
            for checksum_arg in FULL_OBJECT_CHECKSUM_ARGS
        ):
            # CRT adds this checksum itself, so it's hidden from botocore
            # while serializing and put back for a redirected attempt.
            provided_checksum_algorithm = call_args.extra_args.pop(
                'ChecksumAlgorithm', None
            )
            checksum_algorithm = (
                provided_checksum_algorithm or 'CRC32'
            ).upper()
            checksum_config = awscrt.s3.S3ChecksumConfig(
                algorithm=awscrt.s3.S3ChecksumAlgorithm[checksum_algorithm],
                location=awscrt.s3.S3ChecksumLocation.TRAILER,
            )
        # Suppress botocore's automatic MD5 calculation by setting an override
        # value that will get deleted in the BotocoreCRTRequestSerializer.
        # As part of the CRT S3 request, we request the CRT S3 client to
        # automatically add trailing checksums to its uploads.
        call_args.extra_args["ContentMD5"] = "override-to-be-removed"

        try:
            make_request_args = self._default_get_make_request_args(
                request_type=request_type,
                call_args=call_args,
                coordinator=coordinator,
                future=future,
                on_done_before_calls=on_done_before_calls,
                on_done_after_calls=on_done_after_calls,
            )
        finally:
            if provided_checksum_algorithm is not None:
                call_args.extra_args['ChecksumAlgorithm'] = (
                    provided_checksum_algorithm
                )
        make_request_args['send_filepath'] = send_filepath
        make_request_args['checksum_config'] = checksum_config
        if self._config is not None:
            make_request_args.update(
                self._get_crt_transfer_config_options(request_type)
            )
        return make_request_args

    def _get_make_request_args_get_object(
        self,
        request_type,
        call_args,
        coordinator,
        future,
        on_done_before_calls,
        on_done_after_calls,
    ):
        recv_filepath = None
        on_body = None
        checksum_config = awscrt.s3.S3ChecksumConfig(validate_response=True)
        if isinstance(call_args.fileobj, str):
            final_filepath = call_args.fileobj
            # A redirected download makes a second CRT request. Both use one
            # temp file so the final done callback cleans up the right one.
            recv_filepath = future.meta.user_context.get(
                self._DOWNLOAD_TEMP_FILENAME
            )
            if recv_filepath is None:
                recv_filepath = self._os_utils.get_temp_filename(
                    final_filepath
                )
                future.meta.user_context[self._DOWNLOAD_TEMP_FILENAME] = (
                    recv_filepath
                )
            on_done_before_calls.append(
                RenameTempFileHandler(
                    coordinator, final_filepath, recv_filepath, self._os_utils
                )
            )
        else:
            on_body = OnBodyFileObjWriter(call_args.fileobj)

        make_request_args = self._default_get_make_request_args(
            request_type=request_type,
            call_args=call_args,
            coordinator=coordinator,
            future=future,
            on_done_before_calls=on_done_before_calls,
            on_done_after_calls=on_done_after_calls,
        )
        make_request_args['recv_filepath'] = recv_filepath
        make_request_args['on_body'] = on_body
        make_request_args['checksum_config'] = checksum_config
        if self._config is not None:
            make_request_args.update(
                self._get_crt_transfer_config_options(request_type)
            )
        return make_request_args

    def _default_get_make_request_args(
        self,
        request_type,
        call_args,
        coordinator,
        future,
        on_done_before_calls,
        on_done_after_calls,
    ):
        make_request_args = {
            'request': self._request_serializer.serialize_http_request(
                request_type, future
            ),
            'type': getattr(
                S3RequestType, request_type.upper(), S3RequestType.DEFAULT
            ),
            'on_done': self.get_crt_callback(
                future,
                'done',
                on_done_before_calls
                + [coordinator.complete_from_done_callback],
                on_done_after_calls,
            ),
            'on_progress': self.get_crt_callback(future, 'progress'),
        }

        # For DEFAULT requests, CRT requires the official S3 operation name.
        # So transform string like "delete_object" -> "DeleteObject".
        if make_request_args['type'] == S3RequestType.DEFAULT:
            make_request_args['operation_name'] = ''.join(
                x.title() for x in request_type.split('_')
            )

        arn_handler = _S3ArnParamHandler()
        if (
            accesspoint_arn_details := arn_handler.handle_arn(call_args.bucket)
        ) and accesspoint_arn_details['region'] == "":
            # Configure our region to `*` to propogate in `x-amz-region-set`
            # for multi-region support in MRAP accesspoints.
            # use_double_uri_encode and should_normalize_uri_path are defaulted to be True
            # But SDK already encoded the URI, and it's for S3, so set both to False
            make_request_args['signing_config'] = AwsSigningConfig(
                algorithm=AwsSigningAlgorithm.V4_ASYMMETRIC,
                region="*",
                use_double_uri_encode=False,
                should_normalize_uri_path=False,
            )
            call_args.bucket = accesspoint_arn_details['resource_name']
        elif is_s3express_bucket(call_args.bucket):
            # use_double_uri_encode and should_normalize_uri_path are defaulted to be True
            # But SDK already encoded the URI, and it's for S3, so set both to False
            make_request_args['signing_config'] = AwsSigningConfig(
                algorithm=AwsSigningAlgorithm.V4_S3EXPRESS,
                use_double_uri_encode=False,
                should_normalize_uri_path=False,
            )
        return make_request_args


class RenameTempFileHandler:
    def __init__(self, coordinator, final_filename, temp_filename, osutil):
        self._coordinator = coordinator
        self._final_filename = final_filename
        self._temp_filename = temp_filename
        self._osutil = osutil

    def __call__(self, **kwargs):
        error = kwargs['error']
        if error:
            self._osutil.remove_file(self._temp_filename)
        else:
            try:
                self._osutil.rename_file(
                    self._temp_filename, self._final_filename
                )
            except Exception as e:
                self._osutil.remove_file(self._temp_filename)
                # This runs after the transfer is marked done, so the error
                # must override that result. Otherwise the download reports
                # success without writing the file.
                self._coordinator.set_exception(e, override=True)


class AfterDoneHandler:
    def __init__(self, coordinator):
        self._coordinator = coordinator

    def __call__(self, **kwargs):
        self._coordinator.set_done_callbacks_complete()


class OnBodyFileObjWriter:
    def __init__(self, fileobj):
        self._fileobj = fileobj

    def __call__(self, chunk, **kwargs):
        self._fileobj.write(chunk)


class _S3ArnParamHandler:
    """Partial port of S3ArnParamHandler from botocore.

    This is used to make a determination on MRAP accesspoints for signing
    purposes. This should be safe to remove once we properly integrate auth
    resolution from Botocore into the CRT transfer integration.
    """

    _RESOURCE_REGEX = re.compile(
        r'^(?P<resource_type>accesspoint|outpost)[/:](?P<resource_name>.+)$'
    )

    def __init__(self):
        self._arn_parser = ArnParser()

    def handle_arn(self, bucket):
        arn_details = self._get_arn_details_from_bucket(bucket)
        if arn_details is None:
            return
        if arn_details['resource_type'] == 'accesspoint':
            return arn_details

    def _get_arn_details_from_bucket(self, bucket):
        try:
            arn_details = self._arn_parser.parse_arn(bucket)
            self._add_resource_type_and_name(arn_details)
            return arn_details
        except InvalidArnException:
            pass
        return None

    def _add_resource_type_and_name(self, arn_details):
        match = self._RESOURCE_REGEX.match(arn_details['resource'])
        if match:
            arn_details['resource_type'] = match.group('resource_type')
            arn_details['resource_name'] = match.group('resource_name')
