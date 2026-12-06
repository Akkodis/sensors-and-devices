"""Example vehicle video receiver.

Receives an H.264 stream over AMQP and renders it with GStreamer. The AMQP
address comes from ``PY5GMETA_AMQP_URL`` or the ``AMQP_*`` environment variables
(see py5gmeta.common.address). ``PY5GMETA_SOURCE_ID`` optionally filters a single
source. Requires GStreamer + PyGObject (``pip install 'py5gmeta[gi]'``).
"""
import logging
import os
import sys

import gi

gi.require_version('Gst', '1.0')
gi.require_version('GstApp', '1.0')
from gi.repository import Gst, GstApp  # noqa: E402,F401

from proton.reactor import Container  # noqa: E402

from py5gmeta.activemq.amqp import VideoReceiver  # noqa: E402
from py5gmeta.common import address  # noqa: E402

logger = logging.getLogger(__name__)


def main():
    Gst.init(sys.argv[1:])

    pipeline = Gst.parse_launch(
        'appsrc caps="video/x-h264, stream-format=byte-stream, alignment=au" name=appsrc '
        '! h264parse config-interval=-1 ! decodebin ! videoconvert ! autovideosink'
    )
    appsrc = pipeline.get_by_name("appsrc")
    appsrc.set_property("format", Gst.Format.TIME)
    appsrc.set_property("block", True)

    if pipeline.set_state(Gst.State.PLAYING) == Gst.StateChangeReturn.FAILURE:
        logger.error("Unable to set the pipeline to the playing state.")
        sys.exit(1)

    url = os.environ.get("PY5GMETA_AMQP_URL") or address.get_message_video_broker_url()
    source_id = os.environ.get("PY5GMETA_SOURCE_ID")
    source_id = int(source_id) if source_id else None

    logger.info("Container RECEIVER on %s", url)
    try:
        # VideoReceiver takes the appsrc explicitly (no caller globals).
        Container(VideoReceiver(url, appsrc=appsrc, source_id=source_id)).run()
    finally:
        pipeline.set_state(Gst.State.NULL)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
