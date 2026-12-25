package kafkainpractice.client

/**
  * Values of the producer's `compression.type`.
  */
enum Compression(val configValue: String) derives CanEqual {

  case None   extends Compression("none")
  case Gzip   extends Compression("gzip")
  case Snappy extends Compression("snappy")
  case Lz4    extends Compression("lz4")
  case Zstd   extends Compression("zstd")

}
