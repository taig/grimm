package io.taig.grimm

import scala.quoted.*
import scala.reflect.NameTransformer
import scala.util.control.Exception.nonFatalCatch

/** The name of a lookup, which is that of the `val` it is declared in. */
private[grimm] object LookupName:
  /** The name of the `val` whose right-hand side this is expanded in. Fails to compile unless that is a plain `val` of
    * the object `R`, so a lookup has one name, and belongs to the read model that it is a member of. It fails for the
    * name of a member that every read model has as well: Scala lets a `val` overload some of them, such as `eq`, which
    * a member selection could then find instead.
    */
  inline def of[R]: String = ${ expand[R] }

  def expand[R: Type](using Quotes): Expr[String] =
    import quotes.reflect.*

    // The compiler expands a macro in a definition of its own
    val declaration = Symbol.spliceOwner.owner
    // The flags of a `val` whose type is inferred can't be read while the compiler infers it. It has done so before it
    // expands this, except in a snippet given to `typeCheckErrors`, which takes a `lazy val` or a `var` for a `val`.
    val flags = nonFatalCatch.opt(declaration.flags).getOrElse(Flags.EmptyFlags)
    val excluded = List(Flags.Lazy, Flags.Mutable, Flags.Synthetic).exists(flags.is)
    val plain = declaration.isValDef && !declaration.isLocalDummy && !excluded
    val member = declaration.owner.flags.is(Flags.Module) && TypeRepr.of[R].classSymbol.contains(declaration.owner)

    if !plain || !member then
      report.errorAndAbort(
        "A lookup is declared as a val of its read model's object, which it is named after: " +
          "object Directory extends ReadModel(…): val bySlug = lookup(…).single"
      )

    val name = NameTransformer.decode(declaration.name)
    val shared = TypeRepr.of[ReadModel[?, ?, ?, ?, ?]].typeSymbol
    // What is private to Grimm is no member to an application
    val taken = (shared.fieldMember(declaration.name) :: shared.methodMember(declaration.name))
      .exists(symbol => !symbol.isNoSymbol && symbol.privateWithin.isEmpty && !symbol.flags.is(Flags.Private))

    if taken then report.errorAndAbort(s"A lookup can't be named $name, which is a member of every read model")
    else Expr(name)
