package com.finops.agent.report

import com.finops.agent.model._
import org.json4s._
import org.json4s.jackson.Serialization
import org.json4s.jackson.Serialization.writePretty
import java.io.{File, PrintWriter}

object ReportWriter {

  implicit val formats: Formats = Serialization.formats(NoTypeHints) + WasteTypeSerializer

  def toJson(report: FinOpsReport): String = writePretty(report)

  def writeToFile(json: String, path: String): Unit = {
    val writer = new PrintWriter(new File(path))
    try writer.write(json) finally writer.close()
  }

  private object WasteTypeSerializer extends CustomSerializer[WasteType](_ => (
    { case JString(s) => s match {
        case "MemoryWaste"  => MemoryWaste
        case "DataSkew"     => DataSkew
        case "ComputeWaste" => ComputeWaste
      }
    },
    { case wt: WasteType => JString(wt match {
        case MemoryWaste  => "MemoryWaste"
        case DataSkew     => "DataSkew"
        case ComputeWaste => "ComputeWaste"
      })
    }
  ))
}
