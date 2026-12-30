//> using scala 3.3.0
//> using dep "co.fs2::fs2-core:3.9.2"
//> using dep "co.fs2::fs2-io:3.9.2"

import cats.effect.ExitCode
import cats.effect.IO
import cats.effect.IOApp
import fs2.io.file.{Files, Path}
import fs2.text

val EntrySplitter = "---------\n"

type Entry = ???

object Main extends IOApp {
  def run(args: List[String]) =
    Files[IO]
      .readAll(Path(args(0))) // 64 * 1024` bytes are read as one chunk
      .through(text.utf8Decode)
      .repartition(s => fs2.Chunk.array(s.split(EntrySplitter)))
      .map(parseEntry)
      .map {
        case None        => fs2.Chunk.empty
        case Some(value) => fs2.Chunk(value)
      }
      .flatMap(fs2.Stream.chunk)
      // Now you can boil or bake it.
      .compile
      .drain >> IO.pure(
      ExitCode.Success
    )

  val parseEntry: String => Option[Entry] = ???
}
