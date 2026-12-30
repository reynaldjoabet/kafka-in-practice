import vulcan.generic.*
import vulcan.Codec

case class KplerProduct(id: Int, name: String)

object KplerProduct {
  implicit val codec: Codec[KplerProduct] = Codec.derive
}
