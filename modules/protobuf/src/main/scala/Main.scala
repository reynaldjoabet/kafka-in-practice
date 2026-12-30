import com.api.v1.greyhoundsidecar.TopicToCreate
import com.Payment.Payment
import com.Payment.Payment.PaymentMethod.{CreditCardNumber, PaypalEmail}
import core.models.{UserinfoResponse, UserinfoResponseAction}
import example.person.Person

@main def Main(): Unit = {
  println(TopicToCreate("topic", Some(2)))
  val person = Person(name = "Alice", age = 25)
  val bytes  = person.toByteArray
  println(bytes.mkString("[", ", ", "]"))
  println(Person.parseFrom(bytes))

  val response = UserinfoResponse(Some("result code"), None, Some(UserinfoResponseAction.OK))
  println(response)
  println(response.withAction(UserinfoResponseAction.FORBIDDEN).withScopes(List("read")))

  // A oneof can hold only one payment method at a time.
  val payment = Payment(CreditCardNumber("4111-1111-1111-1111"))
  println(payment)
  println(payment.withPaymentMethod(PaypalEmail("user@example.com")))
}
