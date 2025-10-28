package com.sparkutils.dmn.sparkless

import com.sparkutils.dmn.sparkless.types.ResultInterfaces.{SUCCEEDED, evalStatusEnding}
import com.sparkutils.dmn.{DMNConfiguration, DMNExecution, DMNFile, DMNInputField, DMNModelService}
import com.sparkutils.quality._
import com.sparkutils.quality.sparkless.ProcessFunctions
import com.sparkutils.quality.sparkless.impl.Processors
import frameless.TypedExpressionEncoder
import org.apache.spark.sql.DataFrame
import org.junit.runner.RunWith
import org.scalatest.{FunSuite, Matchers}
import org.scalatestplus.junit.JUnitRunner


case class OneToOne[A](`evaluate a thing_dmnEvalStatus`: Byte, `evaluate a thing`: A)

//import scala.collection.immutable.Seq
@RunWith(classOf[JUnitRunner])
class QualityTest extends FunSuite with Matchers with TestUtils {

  val ns = "decisions"

  val dmnFiles = scala.collection.immutable.Seq(
    DMNFile("common.dmn",
      this.getClass.getClassLoader.getResourceAsStream("common.dmn").readAllBytes()
    ),
    DMNFile("decisions.dmn",
      this.getClass.getClassLoader.getResourceAsStream("decisions.dmn").readAllBytes()
    )
  )
  val dmnModel = DMNModelService(ns, ns, Some("DQService"), "struct<evaluate: array<boolean>>")
  val dataBasis = Seq(
    TestData("US", "a", 1, 1, "sales"),
    TestData("UK", "a", 1, 2, "marketing"),
    TestData("CH", "a", 1, 3, "hr"),
    TestData("MX", "a", 1, 4, "it"),
    TestData("BR", "a", 1, 5, "ops"),
  )
  val dataBasisNulls = Seq(
    TestData(null, null, 1, 1, "sales"),
    TestData("UK", "a", 1, 2, null),
    TestData("CH", null, 1, 3, "hr"),
    TestData(null, "a", 1, 4, "it"),
    TestData(null, "a", 1, 5, null),
  )


  val ons = "onetoone"

  val odmnFiles = scala.collection.immutable.Seq(
    DMNFile("onetoone.dmn",
      this.getClass.getClassLoader.getResourceAsStream("onetoone.dmn").readAllBytes()
    )
  )

  def odmnModel(resDDL: String) = DMNModelService(ons, ons, None, s"struct<`evaluate a thing_dmnEvalStatus`: Byte, `evaluate a thing`: $resDDL>")


  test("Kogito using quality") {
    import sparkSession.implicits._

    val ds = dataBasis

    val processor = Processors.processFactory[TestData,OneToOne[TestData]]((ds) =>
      {
        val fields = scala.collection.immutable.Seq(DMNInputField("struct(*)",
          "",//struct<location: String, idPrefix: String, id: Int, page: Long, department: String>",
          "inputData")
        );

        var resultDDL = "struct<location: String, idPrefix: String, id: Int, page: Long, department: String>";
        val exec = DMNExecution(odmnFiles, odmnModel(resultDDL), fields, configuration = DMNConfiguration(options = "useTreeMap=nottrue")) // triggers the case of a bad boolean parse
        ds.withColumn("quality", com.sparkutils.dmn.DMN.dmnEval(exec))

      } ,1, compile = inCodegen).instance
    ds.map(r => processor(r).`evaluate a thing`) shouldBe dataBasis
  }
}

