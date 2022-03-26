As we all know, any data workflow comes down to three major steps - Read, Transform and Write. Keeping that in mind, we have created a generic DSL (FlowDSL) that can be used for any data workload. Currently, only Spark and Beam are supported but the support for other frameworks like BigQuery, Kafka, etc. can be extended easily. This library also uses some of our internally designed libraries like Data IO and Data Expectations which also work on the concept of a Free DSL and can also be extended to other frameworks easily.

This is how the high-level DSL looks like:

```scala
object FlowDSL {

  final case class LoadSources[A](sources: List[Source[A]]) extends FlowDSL[A]

  final case class LoadUserDefinedFunctions[A](udfs: List[FlowUDF[A]]) extends FlowDSL[A]

  final case class RunTransformations[A](transformations: List[Transformation[A]]) extends FlowDSL[A]

  final case class WriteToSinks[A](sinks: List[Sink[A]]) extends FlowDSL[A]

}
```

The low level components that fit into this DSL are Source, FlowUDF, Transformation and Sink. They all use the concept of Generics to help increase extensibility across various frameworks.

# Spark DSL

## Source

The basic function of a source is to load data from it. Data IO’s functionality is used here to load a dataFrame and also assign a tableName to it

```scala
trait Source[A] {
  def load(): (String, A)
}

final case class SparkSource(tableName: String, sparkLoader: SparkLoader)(implicit spark: SparkSession) extends Source[DataFrame] {
  override def load(): (String, DataFrame) = (tableName, sparkLoader.buildUnsafe)
}
```

## FlowUDF

UDFs (User Defined Functions) can be loaded into the context of the framework (SparkContext in this case) using the register for the user to be able to use it in a transformation by its name.

```scala
trait FlowUDF[A] {
  def register(): A
}

final case class SparkUDF(name: String, function: UserDefinedFunction)(implicit spark: SparkSession) extends FlowUDF[Unit] {
  override def register(): Unit = spark.udf.register(name, function)
}
```

## Transformation

The transformations that we generally run in our pipelines are of two types - SQL Query and Processor. In case of Spark, to run a Spark SQL transformation on a DataFrame, it needs to be present in the SparkContext. For that, preprocess and postprocess methods have been provided that move the dataframes to the context. The user can extend SparkProcessor in their own code and choose to implement the process method in the case where they want to run a Processor transformation.

```scala
trait Transformation[A] {
  def preprocess(inputTables: Map[String, A]): Map[String, A]
  def process(inputTables: Map[String, A], readOnlyGlobalCache: Map[String, Any]): Map[String, A]
  def postprocess(outputTables: Map[String, A]): Map[String, A]
}

abstract class SQLQueryProcessor[A](name: String, query: String) extends Transformation[A]

final case class SparkSQLQueryProcessor(name: String, query: String)(implicit spark: SparkSession) extends SQLQueryProcessor[DataFrame](name, query) {
  override def preprocess(inputTables: Map[String, DataFrame]): Map[String, DataFrame] = inputTables.moveTablesToContext
  override def process(inputTables: Map[String, DataFrame], readOnlyGlobalCache: Map[String, Any]): Map[String, DataFrame] = Map(name -> spark.sql(query))
  override def postprocess(outputTables: Map[String, DataFrame]): Map[String, DataFrame] = outputTables.moveTablesToContext
}

abstract class SparkProcessor extends Transformation[DataFrame] {
  def preprocess(inputTables: Map[String, DataFrame]): Map[String, DataFrame] = inputTables.moveTablesToContext
  def postprocess(outputTables: Map[String, DataFrame]): Map[String, DataFrame] = outputTables.moveTablesToContext
}
```

## Sink

Sinks are places where we write data. Functionality to write a required dataFrame based on the tableName has been provided.

```scala
trait Sink[A] {
  def write(inputTables: Map[String, A]): Unit
}

final case class SparkSink(tableName: String, sinkWriter: SparkWriter) extends Sink[DataFrame] {
  override def write(inputTables: Map[String, DataFrame]): Unit = sinkWriter.buildUnsafe(inputTables(tableName))
}
```

# Interpreters

Interpreters are ways to let the code know how to interpret the Free FlowDSL. Each step/component will have a different execution. Currently only a Spark interpreter is available but a similar interpreter for BigQuery, Beam or Kafka can be written easily.

## Spark Interpreter

```scala
object SparkInterpreters {

  type SparkFlow[A] = State[Map[String, DataFrame], A]

  def sparkFlowInterpreter()(implicit spark: SparkSession): FunctionK[FlowDSL, SparkFlow] = new FunctionK[FlowDSL, SparkFlow] {
    override def apply[A](feature: FlowDSL[A]): SparkFlow[A] = State {
      context =>
        feature match {
          case LoadSources(sources) => ...
          case LoadUserDefinedFunctions(udfs) => ...
          case RunTransformations(transformations) => ...
          case WriteToSinks(sinks) => ...
        }
    }
  }
}
```

# Usage

The usage of the FlowDSL is quite simple for running any sorts of transformations.

```scala
// definitions of required low level components
val sources: List[Source[DataFrame]] = List(
  SparkSource("dataFrame", SparkLoader.avro.load("src/test/resources/input-path"))
)

val dummyUDF: UserDefinedFunction = udf((column: String) => s"$column ABC")
val sumUDF: UserDefinedFunction = udf((column1: String, column2: String) => s"$column1|$column2")

val udfs: List[FlowUDF[Unit]] = List(
  SparkUDF("dummyFunc", dummyUDF),
  SparkUDF("sumFunc", sumUDF)
)

val transformations: List[Transformation[DataFrame]] = List(
  SparkSQLQueryProcessor("dataFrame2", "select *, 'abc' as newCol from dataFrame"),
  SparkSQLQueryProcessor("dataFrame3", "select DeviceId, newCol from dataFrame2"),
  SparkSQLQueryProcessor("dataFrame4", "select Common_DataPartnerID, Demographic_Country, Common_TS from dataFrame2"),
  new CustomProcessor,
  SparkSQLQueryProcessor("dataFrame7", "select *, dummyFunc(newCol) as newCol2, sumFunc(newCol, random) as newCol3 from dataFrame6")
)

val sinks: List[Sink[DataFrame]] = List(
  SparkSink("dataFrame5", SparkWriter.avro.save("src/test/resources/output-path1")),
  SparkSink("dataFrame6", SparkWriter.avro.save("src/test/resources/output-path2")),
  SparkSink("dataFrame7", SparkWriter.avro.save("src/test/resources/output-path3"))
)

// running the flow
Production.runE2ESparkFlow(sources, udfs, transformations, sinks)
```