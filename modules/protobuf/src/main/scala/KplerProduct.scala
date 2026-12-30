import vulcan.generic.*
import vulcan.Codec

case class KplerProduct(id: Int, name: String)

object KplerProduct {
  given codec: Codec[KplerProduct] = Codec.derive
}
