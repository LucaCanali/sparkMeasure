package ch.cern.sparkmeasure

import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.client.WireMock._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.ServerSocket

class PushGatewayTest extends AnyFlatSpec with Matchers {

  /** Get available ip port */
  var ip_port = 0
  try {
    val socket = new ServerSocket(ip_port)
    ip_port = socket.getLocalPort
    socket.close
  }
  catch {
    case _: Throwable =>
  }

  if (ip_port == 0) {
    it should "get available ip port" in {
      (ip_port > 0) shouldEqual true
    }
  } else {

    /** Run wiremock server on local machine with the port */
    val wireMockServer = new WireMockServer(ip_port)


    /** Init class PushGateway */
    val serverIPnPort = s"localhost:" + ip_port.toString
    val metricsJob = s"aaa_job"

    val pushGateway = PushGateway(
      PushgatewayConfig(
        serverIPnPort = serverIPnPort,
        jobName = metricsJob
      )
    )


    /** Check metric name validation for Prometheus */
    it should "accept label name containing letters and underscores" in {
      pushGateway.validateLabel(s"aaa_label") shouldEqual s"aaa_label"
    }

    it should "change label name containing other symbols and trim spaces" in {
      pushGateway.validateLabel(s" #aaa(label): ") shouldEqual s"aaa_label"
    }

    it should "accept metric name containing letters, underscores and colons" in {
      pushGateway.validateMetric(s"aaa_metric:") shouldEqual s"aaa_metric:"
    }

    it should "change metric name containing other symbols and trim spaces" in {
      pushGateway.validateMetric(s" #aaa(metric) ") shouldEqual s"aaa_metric"
    }


    /** Metrics data to send */
    val metricsType = s"metricsType"
    val labelName = s"labelName"
    val labelValue = s"labelValue"
    val urlBase = s"/metrics/job/" + metricsJob + s"/instance/sparkMeasure"
    val urlFull = urlBase + s"/type/" + metricsType + s"/" + labelName + s"/" + labelValue

    val content_type = s"text/plain; version=0.0.4"
    val str_metrics = s"str_metrics"


    wireMockServer.start()

    wireMockServer.stubFor(post(urlEqualTo(urlFull))
      .withHeader("Content-Type", equalTo(content_type))
      .withRequestBody(containing(str_metrics))
      .willReturn(
        aResponse()
          .withStatus(200)
      )
    )


    /** Send metrics */
    pushGateway.post(str_metrics, metricsType, labelName, labelValue)


    /** Check sent request */
    val reqList = wireMockServer.findAll(postRequestedFor(urlEqualTo(urlFull))
      .withHeader("Content-Type", equalTo(content_type))
      .withRequestBody(containing(str_metrics))
    )

    it should "send one post request with parameters to pushGateway" in {
      reqList.size() shouldEqual 1
    }


    /** Send metrics with missing or invalid label names, the default label name is expected */
    val urlNoLabelName = urlBase + s"/type/" + metricsType + s"/NoLabelName/" + labelValue

    wireMockServer.stubFor(post(urlEqualTo(urlNoLabelName))
      .willReturn(
        aResponse()
          .withStatus(200)
      )
    )

    pushGateway.post(str_metrics, metricsType, s"", labelValue)
    pushGateway.post(str_metrics, metricsType, null, labelValue)
    pushGateway.post(str_metrics, metricsType, " \t\n", labelValue)
    pushGateway.post(str_metrics, metricsType, "#!@:", labelValue)

    val reqListNoLabelName = wireMockServer.findAll(postRequestedFor(urlEqualTo(urlNoLabelName)))

    it should "use default label name if label name is empty, null or sanitizes to empty" in {
      reqListNoLabelName.size() shouldEqual 4
    }


    wireMockServer.stop()
  }

}
