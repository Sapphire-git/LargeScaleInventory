"""Shared lossless Parquet staging check for local Silver and Gold exports."""


def write_checked(frame, path, *, by_status=False):
    uri = path.resolve().as_uri()
    writer = frame.write.mode("errorifexists")
    if by_status:
        writer = writer.partitionBy("status")
    writer.parquet(uri)
    actual = frame.sparkSession.read.parquet(uri).select(*frame.columns)
    if (frame.dtypes != actual.dtypes or frame.exceptAll(actual).take(1)
            or actual.exceptAll(frame).take(1)):
        raise ValueError(f"Staged {path.name} differs from its input")
