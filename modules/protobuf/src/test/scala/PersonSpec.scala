import model.addressbook.Person

class PersonSpec extends munit.FunSuite {

  test("Person preserves present and absent email fields across a protobuf round trip") {
    List(Some("alice@example.com"), None).foreach { email =>
      val person = Person("Alice", 42, email)
      assertEquals(Person.parseFrom(person.toByteArray), person)
    }
  }

}
