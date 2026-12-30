import vulcan.generic.*
import vulcan.Codec

case class KplerProductWithAliases(id: Int, name: String, aliases: List[String])

object KplerProductWithAliases {
  given codec: Codec[KplerProductWithAliases] = Codec.derive
}
