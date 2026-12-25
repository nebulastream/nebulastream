/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/
/// clang-tidy check `nautilus-loop-without-static-iteration`.
///
/// A loop whose condition is a plain C++ value runs while tracing: Nautilus unrolls it. Every iteration then traces the same
/// operations at the same call sites. Nautilus tells iterations apart only by the snapshot (call sites + static values + alive
/// traced values). If two iterations end up with the same snapshot, tracing either throws "constant loop" (same block) or
/// silently merges the later iteration into the earlier one (different block). nautilus::static_iterable and a
/// nautilus::static_val counter put the iteration into the snapshot, so every iteration differs by construction.

#include <NautilusTidyUtils.hpp>

namespace nes::tidy
{
using namespace detail;

namespace
{
class LoopWithoutStaticIterationCheck : public ClangTidyCheck
{
public:
    LoopWithoutStaticIterationCheck(StringRef name, ClangTidyContext* context) : ClangTidyCheck(name, context) { }

    bool isLanguageVersionSupported(const LangOptions& lang) const override { return lang.CPlusPlus; }

    void registerMatchers(MatchFinder* finder) override
    {
        finder->addMatcher(functionDecl(isDefinition(), unless(cxxMethodDecl(ofClass(cxxRecordDecl(isLambda()))))).bind("function"), this);
    }

    void check(const MatchFinder::MatchResult& result) override
    {
        const auto* function = result.Nodes.getNodeAs<FunctionDecl>("function");
        if (function->isDependentContext() || function->getBody() == nullptr)
            return;
        context = result.Context;
        traverse(function->getBody());
    }

private:
    ASTContext* context = nullptr;
    TypeQueries types;

    /// Whether executing the statement traces an operation
    bool tracesOperation(const Stmt* s)
    {
        /// Defining a lambda executes nothing; its body is traced where the lambda is called
        if (s == nullptr || isa<LambdaExpr>(s))
            return false;
        if (const auto* e = dyn_cast<Expr>(s); e != nullptr && types.containsVal(e->getType()))
            return true;
        if (const auto* call = dyn_cast<CallExpr>(s))
        {
            if (const auto* fd = call->getDirectCallee())
            {
                if (fd->getIdentifier() != nullptr && fd->getName() == "invoke" && isInNamespace(fd, "nautilus"))
                    return true;
                if (types.containsVal(fd->getReturnType(), true))
                    return true;
                for (const auto* param : fd->parameters())
                    if (types.containsVal(param->getType(), true))
                        return true;
            }
            if (const auto* member = dyn_cast<CXXMemberCallExpr>(call); member != nullptr && member->getImplicitObjectArgument() != nullptr
                && types.containsVal(member->getImplicitObjectArgument()->getType(), true))
                return true;
        }
        for (const Stmt* child : s->children())
            if (tracesOperation(child))
                return true;
        return false;
    }

    /// Whether the statement uses a nautilus static helper (static_val, static_iterable, static_iterator, ...)
    static bool usesStaticHelper(const Stmt* s)
    {
        if (s == nullptr)
            return false;
        if (const auto* e = dyn_cast<Expr>(s); e != nullptr && !e->getType().isNull())
        {
            if (const auto* rd = e->getType().getNonReferenceType().getCanonicalType()->getAsCXXRecordDecl();
                rd != nullptr && rd->getName().starts_with("static_") && isInNamespace(rd, "nautilus"))
                return true;
        }
        if (const auto* declStmt = dyn_cast<DeclStmt>(s))
            for (const Decl* d : declStmt->decls())
                if (const auto* var = dyn_cast<VarDecl>(d))
                    if (const auto* rd = var->getType().getNonReferenceType().getCanonicalType()->getAsCXXRecordDecl();
                        rd != nullptr && rd->getName().starts_with("static_") && isInNamespace(rd, "nautilus"))
                        return true;
        for (const Stmt* child : s->children())
            if (usesStaticHelper(child))
                return true;
        return false;
    }

    void checkLoop(const Stmt* loop, const Expr* cond, const Stmt* iterationParts, const Stmt* body, StringRef kind)
    {
        /// `do { ... } while (0)`, e.g. in macros, runs exactly once: no two iterations can look alike
        if (const auto* d = dyn_cast<DoStmt>(loop))
            if (const auto value = d->getCond()->getIntegerConstantExpr(*context); value && value->isZero())
                return;
        if (types.isTracedCondition(cond))
            return; /// a traced loop: it stays a loop in the trace
        if (usesStaticHelper(iterationParts))
            return;
        if (!tracesOperation(body))
            return;
        diag(
            loop->getBeginLoc(),
            "%0 loop runs while tracing and its body traces operations; iterate with nautilus::static_iterable or a "
            "nautilus::static_val counter, so that Nautilus can tell the iterations apart")
            << kind;
    }

    void traverse(const Stmt* s)
    {
        if (s == nullptr)
            return;
        if (const auto* lambda = dyn_cast<LambdaExpr>(s))
        {
            traverse(lambda->getBody());
            return;
        }
        if (const auto* f = dyn_cast<ForStmt>(s))
        {
            /// The static helper can sit in the init (static_val counter) or in the condition/increment
            const Stmt* parts[] = {f->getInit(), f->getCond(), f->getInc()};
            bool usesStatic = false;
            for (const Stmt* part : parts)
                usesStatic = usesStatic || usesStaticHelper(part);
            if (!usesStatic)
                checkLoop(f, f->getCond(), nullptr, f->getBody(), "for");
        }
        else if (const auto* r = dyn_cast<CXXForRangeStmt>(s))
            checkLoop(r, r->getCond(), r->getBeginStmt(), r->getBody(), "range-based for");
        else if (const auto* w = dyn_cast<WhileStmt>(s))
            checkLoop(w, w->getCond(), w->getCond(), w->getBody(), "while");
        else if (const auto* d = dyn_cast<DoStmt>(s))
            checkLoop(d, d->getCond(), d->getCond(), d->getBody(), "do-while");
        for (const Stmt* child : s->children())
            traverse(child);
    }
};
}

void registerLoopWithoutStaticIterationCheck(ClangTidyCheckFactories& factories)
{
    factories.registerCheck<LoopWithoutStaticIterationCheck>("nautilus-loop-without-static-iteration");
}
}
