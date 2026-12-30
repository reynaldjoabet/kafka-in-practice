import scala.deriving.Mirror

import com.*
import com.api.v1.greyhoundsidecar.*
import com.vehicle.models.*
import com.Payment.Payment
import com.Payment.Payment.PaymentMethod.CreditCardNumber
import com.Payment.Payment.PaymentMethod.PaypalEmail
import example.person.Person
import io.grpc.Contexts

object Main extends App {

  println("Hello, World!")

  val person = Person(name = "Alice", age = 25)
  println(person)

  // val request = HandleMessagesRequest(
  //     topic = topic,
  //     group = group,
  //     records = recordBatch.records.map { record =>
  //       Record(partition = record.partition, offset = record.offset, payload = Some(record.value), key = record.key)
  //     }
  //   )

  val topic: TopicToCreate = TopicToCreate("topic", Some(2))

  val person2 = Person(name = "Alex", age = 25)
  // Serialize to Protobuf binary format

  val binaryData: Array[Byte] = person.toByteArray

  println(binaryData)

  // Deserialize on the receiving side

  val receivedPerson = Person.parseFrom(binaryData)
  println(receivedPerson.name) // Alice
  println(receivedPerson)

  import core.models.* // .models.*

  val resp =
    UserinfoResponse(Some("rsult code"), None, Some(UserinfoResponseAction.OK))

  println(resp)

  val byte =
    resp.withAction(UserinfoResponseAction.FORBIDDEN).toByteString.toString()

  resp.withScopes(List(""))

  println(byte)

  trait TC[A]

  inline def gen[A](using m: Mirror.SumOf[A]): TC[A] = {

    val subTypes: Tuple.Map[m.MirroredElemTypes, TC] =
      compiletime.summonAll[Tuple.Map[m.MirroredElemTypes, TC]]
    new TC[A] {
      ??? // given(a:A),we can then use subTypes(m.ordinal(a)).asInstanceOf[TC[A]]
      val a: A = ???
      // subTypes(m.ordinal(a)).asInstanceOf[TC[A]]
      // subTypes.productElement(m.ordinal(a)).asInstanceOf[TC[A]]
    }
  }

  import com.si.*

  val creditCardPayment = Payment(CreditCardNumber("4111-1111-1111-1111"))
  val paypalPayment     = Payment(PaypalEmail("user@example.com"))

// Switching the method clears the previous one
  var payment = creditCardPayment
  println(payment) // Payment(Some(CreditCardNumber(4111-1111-1111-1111)))

  payment = paypalPayment
  println(payment) // Payment(Some(PaypalEmail(user@example.com)))

}
