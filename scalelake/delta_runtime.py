"""Pin the Delta Lake artifacts needed by the Spark image."""

from scalelake.maven import prepare_jar

DELTA_VERSION = "3.3.3"
JARS = {
    "delta-spark_2.12": "4912bf902a1c453aba3bd838ff212dedd357155212f9bb37a6b47d97f2827ebc",
    "delta-storage": "45ad193053fd30cebe6d9ab1889873cde39b223a0f210e00ebee8b6642476901",
}


def prepare_delta_jars(cache):
    return [
        prepare_jar(
            cache, group="io.delta", artifact=artifact, version=DELTA_VERSION, sha256=digest
        )
        for artifact, digest in JARS.items()
    ]
