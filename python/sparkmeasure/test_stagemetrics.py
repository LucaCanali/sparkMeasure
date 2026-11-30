# Test for sparkmeasure/stagemetrics.py
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from . import StageMetrics, TaskMetrics
from .testutils import setup_sparksession


@pytest.mark.parametrize("wrapper", [StageMetrics, TaskMetrics])
def test_metrics_constructor_reports_missing_jar(wrapper):
    jvm = Mock()
    spark = SimpleNamespace(sparkContext=SimpleNamespace(_jvm=jvm), _jsparkSession=object())
    cause = TypeError("'JavaPackage' object is not callable")
    getattr(jvm.ch.cern.sparkmeasure, wrapper.__name__).side_effect = cause

    with pytest.raises(RuntimeError, match=f"Could not initialize sparkMeasure {wrapper.__name__}") as exc:
        wrapper(spark)

    assert "spark.jars.packages" in str(exc.value)
    assert exc.value.__cause__ is cause


def test_stagemetrics(setup_sparksession):
    spark = setup_sparksession
    stagemetrics = StageMetrics(spark)

    stagemetrics.begin()
    spark.sql("select count(*) from range(1000) cross join range(1000) cross join range(1000)").show()
    stagemetrics.end()

    # print report to standard output
    stagemetrics.print_report()

    # get metrics data as a dictionary
    metrics = stagemetrics.aggregate_stagemetrics()
    print(f"metrics elapsedTime = {metrics.get('elapsedTime')}")
    assert metrics.get('elapsedTime') > 0

    # map metrics into Spark DataFrames
    df = stagemetrics.create_stagemetrics_DF("PerfStageMetrics")
    aggregatedDF = stagemetrics.aggregate_stagemetrics_DF("PerfStageMetrics")

    assert df.count() > 0
    assert aggregatedDF.count() > 0

    spark.stop()
