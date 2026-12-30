import scala.annotation.implicitNotFound
val tuple = (1, "Scala 3", true)
tuple(n = 1)

import scala.annotation.nowarn
import scala.deriving.Mirror

trait TC[A] {
  def show(a: A): Unit
}

@nowarn
inline def gen[A](using m: Mirror.SumOf[A]): TC[A] = {
  val subTypes = compiletime
    .summonAll[Tuple.Map[m.MirroredElemTypes, TC]]
    .toList
    .asInstanceOf[List[TC[A]]]

  new TC[A] {
    def show(a: A): Unit =
      subTypes(m.ordinal(a)).asInstanceOf[TC[A]].show(a)
  }

//   subTypes.get(typeName) orElse subTypes.get(typeName.dropRight(1)) match {
//           case Some(tc) => tc.show(a)
//           case None => throw new Exception(s"There is no TC typeclass instance for $typeName")
//         }

// subTypes
//   .getOrElse(typeName.stripSuffix("$"), throw new Exception(s"There is no TC typeclass instance for $typeName"))
//   .show(a)

}

sealed trait Parent
case class A() extends Parent
object A {
  given TC[A] = new TC[A] {
    def show(a: A): Unit = println("a")
  }
}
case class B() extends Parent
object B {
  given TC[B] = new TC[B] {
    def show(a: B): Unit = println("b")
  }
}
object C extends Parent {
  given TC[C.type] = new TC[C.type] {
    def show(a: C.type): Unit = println("c")
  }
}

val tc = gen[Parent]
tc.show(A())
tc.show(B())
tc.show(C)

case class User(name: String, age: Int)

inline def findAllSubTypeNames[A](using m: Mirror.SumOf[A]): Seq[String] =
  findAllSubTypes.map(_.getClass.getSimpleName.stripSuffix("$"))

inline def findAllSubTypes[A](using m: Mirror.SumOf[A]): Seq[A] =
  compiletime
    .summonAll[Tuple.Map[m.MirroredElemTypes, ValueOf]]
    .productIterator
    .map { case v: ValueOf[A @unchecked] =>
      v.value
    }
    .toSeq

@implicitNotFound("Cannot find IntToEnum[${T}] instance for ${T}")
trait IntToEnum[T] {
  def from(ordinal: Int): T
}

inline def derivedd[T <: reflect.Enum](using
    m: Mirror.SumOf[T]
): IntToEnum[T] = {
  val elemInstances =
    compiletime
      .summonAll[Tuple.Map[m.MirroredElemTypes, ValueOf]]
      .productIterator
      .asInstanceOf[Iterator[ValueOf[T]]]
      .map(_.value)
  val productArity =
    compiletime.summonAll[Tuple.Map[m.MirroredElemLabels, ValueOf]].productArity
  val mapping = (0 until productArity).toSeq.zip(elemInstances.toSeq).toMap
  (ordinal: Int) => {
    if (ordinal < 0 || ordinal >= productArity) {
      throw new ArrayIndexOutOfBoundsException(
        s"Valid enumeration ordinal is 0 to $productArity"
      )
    }
    mapping(ordinal)
  }
}

inline def deriveEnum[T](using m: Mirror.SumOf[T]): Map[String, T] = {
  val elemInstances =
    compiletime
      .summonAll[Tuple.Map[m.MirroredElemTypes, ValueOf]]
      .productIterator
      .asInstanceOf[Iterator[ValueOf[T]]]
      .map(_.value)

  val elemNames =
    compiletime
      .summonAll[Tuple.Map[m.MirroredElemLabels, ValueOf]]
      .productIterator
      .asInstanceOf[Iterator[ValueOf[String]]]
      .map(_.value)

  val mapping = elemNames.zip(elemInstances).toMap

  mapping
}

@SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
inline def stringEnumDecoder[T](using m: Mirror.SumOf[T]): String => T ={
  val elemInstances =
    compiletime
      .summonAll[Tuple.Map[m.MirroredElemTypes, ValueOf]]
      .productIterator
      .asInstanceOf[Iterator[ValueOf[T]]]
      .map(_.value)
  val elemNames =
    compiletime
      .summonAll[Tuple.Map[m.MirroredElemLabels, ValueOf]]
      .productIterator
      .asInstanceOf[Iterator[ValueOf[String]]]
      .map(_.value)
  val mapping = elemNames.zip(elemInstances).toMap
  name => mapping(name)
}

@SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
inline def stringIsEnum[T](using m: Mirror.SumOf[T]): String => Boolean ={
  val elemInstances =
    compiletime
      .summonAll[Tuple.Map[m.MirroredElemTypes, ValueOf]]
      .productIterator
      .asInstanceOf[Iterator[ValueOf[T]]]
      .map(_.value)
  val elemNames =
    compiletime
      .summonAll[Tuple.Map[m.MirroredElemLabels, ValueOf]]
      .productIterator
      .asInstanceOf[Iterator[ValueOf[String]]]
      .map(_.value)
  val mapping = elemNames.zip(elemInstances).toMap
  name => mapping.contains(name)
}

@SuppressWarnings(Array("scalafix:DisableSyntax.asInstanceOf"))
inline def stringEnumEncoder[T](using m: Mirror.SumOf[T]): T => String ={
  val elemInstances =
    compiletime
      .summonAll[Tuple.Map[m.MirroredElemTypes, ValueOf]]
      .productIterator
      .asInstanceOf[Iterator[ValueOf[T]]]
      .map(_.value)
  val elemNames =
    compiletime
      .summonAll[Tuple.Map[m.MirroredElemLabels, ValueOf]]
      .productIterator
      .asInstanceOf[Iterator[ValueOf[String]]]
      .map(_.value)
  val mapping = elemInstances.zip(elemNames).toMap
  mapping.apply
}

/**
  * Returns the field names of a case class
  */
protected def fieldNames[A <: Product](a: A): Seq[String] =
  a.productElementNames.toSeq

protected def fieldValues[A <: Product](a: A): Seq[Any] =
  a.productIterator.toSeq

@implicitNotFound("Could not find an implicit NativeConverter[${A}]")
trait NativeConverter[A] {}
private inline def summonElementConverters[A](m: Mirror.Of[A]): IArray[Object] =
  compiletime.summonAll[Tuple.Map[m.MirroredElemTypes, NativeConverter]].toIArray

import core.models.*

val resp =
  UserinfoResponse(Some("rsult code"), None, Some(UserinfoResponseAction.OK))

resp.withAction(UserinfoResponseAction.UNAUTHORIZED)

case class Endpoint(serviceName: String, ipv4: String, port: Int)

case class Annotation(timestamp: Long, value: String)

case class Span(
    traceId: String,
    name: String,
    id: String,
    parentId: Option[String] = None,
    timestamp: Long,
    duration: Long,
    localEndpoint: Endpoint,
    remoteEndpoint: Option[Endpoint] = None,
    annotations: Option[List[Annotation]] = None,
    tags: Option[Map[String, String]] = None
)

import com.raft.*

VoteRequest()

VoteResponse()

ServeClientReply()

ServeClientArgs()

//RaftServiceGrpc.RaftService.bindService()

import com.raft2.*

AppendEntriesReq()

AppendEntriesResp()

RequestVoteReq()

RequestVoteResp()

import com.raft3.*

AppendEntriesRequest()

AppendEntriesResponse()
LogEntry()

RequestVoteRequest()

RequestVoteResponse()

import com.raft4.*

AppendEntriesArgs()

AppendEntriesReply()

HeartBeatArgs()

HeartBeatReply()

InstallSnapshotArgs()

InstallSnapshotReply()

com.raft4.LogEntry()

RequestVoteArgs()

RequestVoteReply()


