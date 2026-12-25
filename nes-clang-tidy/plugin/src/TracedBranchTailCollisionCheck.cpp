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
/// clang-tidy check `nautilus-traced-branch-tail-collision` (nautilus#487).
///
/// Nautilus identifies a traced operation by the return addresses on the stack. If both paths of a traced condition end in the
/// same traced operation (the same function after inlining: a call, an inlined wrapper or lambda, `invoke`, an operator on a val),
/// the host compiler can merge the two calls into one call instruction (tail merging, from -O1 on). Both paths then reach the
/// operation with the same tag; if the same values are alive on both, tracing merges the second path into the first, and the
/// compiled code runs the first path's operation with the first path's arguments on both paths. The check reports two tails
/// that end in the same traced operation with different arguments.

#include <llvm/ADT/DenseSet.h>
#include <NautilusTidyUtils.hpp>

namespace nes::tidy
{
using namespace detail;

namespace
{
class TracedBranchTailCollisionCheck : public ClangTidyCheck
{
public:
    TracedBranchTailCollisionCheck(StringRef name, ClangTidyContext* context) : ClangTidyCheck(name, context) { }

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
    TypeQueries types;
    ASTContext* context = nullptr;
    /// The ifs of an else-if chain that were already compared from the chain's head
    llvm::DenseSet<const IfStmt*> chainMembers;

    /// The last statement executed in s when it completes normally
    static const Stmt* lastStatement(const Stmt* s)
    {
        while (const auto* compound = dyn_cast_or_null<CompoundStmt>(s))
        {
            if (compound->body_empty())
                return nullptr;
            s = compound->body_back();
        }
        if (const auto* attributed = dyn_cast_or_null<AttributedStmt>(s))
            return lastStatement(attributed->getSubStmt());
        return s;
    }

    /// The expression a tail statement ends with: `return e;` or an expression statement. Assignments are left out: in the
    /// experiments (T6) an assignment in both branches followed by common code merged correctly.
    static const Expr* tailExpression(const Stmt* s)
    {
        const Expr* e = nullptr;
        if (const auto* ret = dyn_cast_or_null<ReturnStmt>(s))
            e = ret->getRetValue();
        else
            e = dyn_cast_or_null<Expr>(s);
        e = strip(e);
        if (e == nullptr)
            return nullptr;
        if (const auto* binary = dyn_cast<BinaryOperator>(e); binary != nullptr && binary->isAssignmentOp())
            return nullptr;
        if (const auto* op = dyn_cast<CXXOperatorCallExpr>(e); op != nullptr && op->isAssignmentOp())
            return nullptr;
        return e;
    }

    /// Strips wrappers that do not change which operation an expression ends in
    static const Expr* strip(const Expr* e)
    {
        while (e != nullptr)
        {
            e = e->IgnoreParenImpCasts();
            if (const auto* cleanups = dyn_cast<ExprWithCleanups>(e))
                e = cleanups->getSubExpr();
            else if (const auto* bind = dyn_cast<CXXBindTemporaryExpr>(e))
                e = bind->getSubExpr();
            else if (const auto* temporary = dyn_cast<MaterializeTemporaryExpr>(e))
                e = temporary->getSubExpr();
            else if (const auto* cast = dyn_cast<CXXFunctionalCastExpr>(e))
                e = cast->getSubExpr();
            else if (
                const auto* construct = dyn_cast<CXXConstructExpr>(e);
                construct != nullptr && construct->getNumArgs() == 1 && !isa<CXXTemporaryObjectExpr>(construct))
                e = construct->getArg(0);
            else
                break;
        }
        return e;
    }

    /// Whether the host compiler may inline the function, so that its last operation becomes the caller's last operation
    static bool mayInline(const FunctionDecl* fd)
    {
        if (fd == nullptr || !fd->hasBody() || fd->hasAttr<NoInlineAttr>())
            return false;
        if (const auto* method = dyn_cast<CXXMethodDecl>(fd); method != nullptr && method->isVirtual())
            return false;
        return !isInNamespace(fd, "nautilus") && !isInNamespace(fd, "std");
    }

    /// The function whose call is the last operation of the expression, looking through functions that may be inlined
    const FunctionDecl* finalOperation(const Expr* e, int depth = 0)
    {
        e = strip(e);
        if (e == nullptr || depth > 8)
            return nullptr;
        const FunctionDecl* callee = nullptr;
        if (const auto* call = dyn_cast<CallExpr>(e))
        {
            callee = call->getDirectCallee();
            if (callee == nullptr)
            {
                /// A call through std::function or a function pointer: no static callee
                return nullptr;
            }
        }
        else if (const auto* construct = dyn_cast<CXXConstructExpr>(e))
            callee = construct->getConstructor();
        else
            return nullptr;

        /// When the callee is inlined, its last operation becomes the caller's; when it is not, the call itself is. A callee
        /// whose last statement is no call (e.g. `return result;`, an assignment) leaves the call as the candidate.
        if (mayInline(callee))
        {
            const FunctionDecl* definition = nullptr;
            callee->hasBody(definition);
            if (const Expr* inner = tailExpression(lastStatement(definition->getBody())))
                if (const FunctionDecl* deeper = finalOperation(inner, depth + 1))
                    return deeper;
        }
        return callee->getCanonicalDecl();
    }

    /// Whether calling the function traces an operation
    bool traces(const FunctionDecl* fd)
    {
        if (fd == nullptr)
            return false;
        if (isInNamespace(fd, "nautilus"))
            return true;
        if (types.containsVal(fd->getReturnType(), true))
            return true;
        for (const auto* param : fd->parameters())
            if (types.containsVal(param->getType(), true))
                return true;
        if (const auto* method = dyn_cast<CXXMethodDecl>(fd); method != nullptr && !method->isStatic())
            return types.containsVal(context->getCanonicalTagType(method->getParent()));
        return false;
    }

    /// Whether every traced input of the expression's own operation names a value that exists before the branch (a variable, a
    /// member of one). A traced input computed in the branch (`q + 1`, a constant) is a new value on each path: the alive sets
    /// then differ, so tracing does not merge the paths (T6: loads through `q + 1` and `p + 1` were correct).
    /// Whether the declaration lies inside the statement (a variable declared in the branch holds a new value on each path)
    bool declaredIn(const Decl* decl, const Stmt* branch) const
    {
        if (decl == nullptr || branch == nullptr)
            return false;
        const auto& sources = context->getSourceManager();
        const SourceRange range = branch->getSourceRange();
        const SourceLocation location = decl->getLocation();
        return !sources.isBeforeInTranslationUnit(location, range.getBegin())
            && !sources.isBeforeInTranslationUnit(range.getEnd(), location);
    }

    bool inputsExistBeforeBranch(const Expr* e, const Stmt* branch)
    {
        e = strip(e);
        llvm::SmallVector<const Expr*, 8> inputs;
        if (const auto* call = dyn_cast<CallExpr>(e))
        {
            for (const Expr* arg : call->arguments())
                inputs.push_back(arg);
            if (const auto* member = dyn_cast<CXXMemberCallExpr>(call))
                inputs.push_back(member->getImplicitObjectArgument());
        }
        else if (const auto* construct = dyn_cast<CXXConstructExpr>(e))
            for (const Expr* arg : construct->arguments())
                inputs.push_back(arg);
        for (const Expr* input : inputs)
        {
            if (input == nullptr || !types.containsVal(input->getType(), true))
                continue; /// a plain C++ input: not in the alive set, so it never prevents the merge
            const Expr* inner = strip(input);
            while (const auto* member = dyn_cast<MemberExpr>(inner))
                inner = strip(member->getBase());
            if (!isa<DeclRefExpr, CXXThisExpr>(inner))
                return false;
            /// A variable declared inside the branch is a new value on this path, like a computed input (T7, variant D)
            if (const auto* ref = dyn_cast<DeclRefExpr>(inner); ref != nullptr && declaredIn(ref->getDecl(), branch))
                return false;
        }
        return true;
    }

    static llvm::SmallVector<const Expr*, 8> inputsOf(const Expr* e)
    {
        llvm::SmallVector<const Expr*, 8> inputs;
        e = strip(e);
        if (const auto* call = dyn_cast<CallExpr>(e))
        {
            if (const auto* member = dyn_cast<CXXMemberCallExpr>(call))
                inputs.push_back(member->getImplicitObjectArgument());
            for (const Expr* arg : call->arguments())
                inputs.push_back(arg);
        }
        else if (const auto* construct = dyn_cast<CXXConstructExpr>(e))
            for (const Expr* arg : construct->arguments())
                inputs.push_back(arg);
        return inputs;
    }

    /// For two calls of the same function: whether the arguments that differ can collide. A differing constant-like plain
    /// argument (number, literal) becomes a new traced constant on each path, so the alive sets differ (T6 constants). Other
    /// plain arguments (function pointers, closures, std::function) decide what runs without being in the snapshot (T6).
    bool differingInputsCanCollide(const Expr* a, const Expr* b)
    {
        const auto inputsA = inputsOf(a);
        const auto inputsB = inputsOf(b);
        if (inputsA.size() != inputsB.size())
            return true;
        for (size_t i = 0; i < inputsA.size(); ++i)
        {
            if (inputsA[i] == nullptr || inputsB[i] == nullptr || structurallyEqual(inputsA[i], inputsB[i]))
                continue;
            if (types.containsVal(inputsA[i]->getType(), true))
                continue; /// checked by inputsExistBeforeBranch
            /// Numbers, enums, bools, string literals and nullptr become new traced constants on each path. Anything else
            /// (function pointers, closures with captures, std::function) decides what runs without being a traced value.
            const Expr* plainA = inputsA[i]->IgnoreParenImpCasts();
            const Expr* plainB = inputsB[i]->IgnoreParenImpCasts();
            const auto constantLike = [](const Expr* e)
            {
                const QualType type = e->getType();
                return type->isArithmeticType() || type->isEnumeralType() || type->isNullPtrType()
                    || isa<StringLiteral, CXXNullPtrLiteralExpr>(e)
                    || (type->isPointerType() && type->getPointeeType()->isAnyCharacterType());
            };
            if (constantLike(plainA) && constantLike(plainB))
                return false;
        }
        return true;
    }

    bool structurallyEqual(const Expr* a, const Expr* b) const
    {
        llvm::FoldingSetNodeID idA;
        llvm::FoldingSetNodeID idB;
        a->Profile(idA, *context, true);
        b->Profile(idB, *context, true);
        return idA == idB;
    }

    /// firstBranch / secondBranch: the statements of the two paths, to tell inputs declared before the branch from those in it
    void compareTails(const Stmt* first, const Stmt* second, const Expr* cond, const Stmt* firstBranch, const Stmt* secondBranch)
    {
        const Expr* a = tailExpression(first);
        const Expr* b = tailExpression(second);
        if (a == nullptr || b == nullptr || structurallyEqual(a, b))
            return;
        const FunctionDecl* opA = finalOperation(a);
        const FunctionDecl* opB = finalOperation(b);
        if (opA == nullptr || opA != opB || !traces(opA))
            return;
        if (!inputsExistBeforeBranch(a, firstBranch) || !inputsExistBeforeBranch(b, secondBranch))
            return;
        const auto* callA = dyn_cast<CallExpr>(strip(a));
        const auto* callB = dyn_cast<CallExpr>(strip(b));
        if (callA != nullptr && callB != nullptr && callA->getDirectCallee() == callB->getDirectCallee()
            && !differingInputsCanCollide(a, b))
            return;
        diag(
            a->getBeginLoc(),
            "both paths of a traced condition end in the traced operation %0 with different arguments; the host compiler can "
            "merge the two calls into one (nautilus#487), and tracing then runs this path's operation with the other path's "
            "arguments; end the paths differently, e.g. choose the arguments first and call once")
            << opA;
        diag(b->getBeginLoc(), "the other path ends here", DiagnosticIDs::Note);
        diag(cond->getBeginLoc(), "traced condition", DiagnosticIDs::Note);
    }

    /// The if that continues an else-if chain: `else if (...)`, or an else block that holds only an if
    static const IfStmt* nextInChain(const IfStmt* i)
    {
        const Stmt* next = i->getElse();
        if (const auto* compound = dyn_cast_or_null<CompoundStmt>(next); compound != nullptr && compound->size() == 1)
            next = compound->body_front();
        const auto* nextIf = dyn_cast_or_null<IfStmt>(next);
        return nextIf != nullptr && !nextIf->isConstexpr() ? nextIf : nullptr;
    }

    /// Compares the final paths of an if / else-if / else chain pairwise: the host compiler can merge the ends of any two paths
    /// that continue at the same place, not only those of one if and its else (T7: the first and the last path of a chain
    /// miscompiled). A pair is decided by the if whose then holds the earlier path; only a traced condition puts both paths
    /// into one trace.
    void compareChain(const IfStmt* head)
    {
        if (head->isConstexpr())
            return;
        llvm::SmallVector<const IfStmt*, 8> chain;
        for (const IfStmt* i = head; i != nullptr; i = nextInChain(i))
        {
            chain.push_back(i);
            chainMembers.insert(i);
        }
        /// Path k (k < chain.size()) is the then of chain[k]; the last path is the else of the last if, when there is one
        llvm::SmallVector<const Stmt*, 8> branches;
        for (const IfStmt* i : chain)
            branches.push_back(i->getThen());
        if (chain.back()->getElse() != nullptr)
            branches.push_back(chain.back()->getElse());
        for (size_t first = 0; first < chain.size(); ++first)
        {
            const Expr* cond = chain[first]->getCond();
            if (!types.isTracedCondition(cond))
                continue;
            for (size_t second = first + 1; second < branches.size(); ++second)
                compareTails(lastStatement(branches[first]), lastStatement(branches[second]), cond, branches[first], branches[second]);
        }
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
        if (const auto* compound = dyn_cast<CompoundStmt>(s))
        {
            /// `if (c) { ...; return f(b, a); } return f(a, b);`: the statement after the if is the other path's tail
            const Stmt* previous = nullptr;
            for (const Stmt* child : compound->body())
            {
                if (const auto* i = dyn_cast_or_null<IfStmt>(previous); i != nullptr && i->getElse() == nullptr && !i->isConstexpr()
                    && types.isTracedCondition(i->getCond()) && isa_and_nonnull<ReturnStmt>(lastStatement(i->getThen())))
                    compareTails(lastStatement(i->getThen()), child, i->getCond(), i->getThen(), child);
                previous = child;
            }
        }
        if (const auto* i = dyn_cast<IfStmt>(s); i != nullptr && !chainMembers.contains(i))
            compareChain(i);
        if (const auto* c = dyn_cast<ConditionalOperator>(s); c != nullptr && types.isTracedCondition(c->getCond()))
            compareTails(c->getTrueExpr(), c->getFalseExpr(), c->getCond(), c->getTrueExpr(), c->getFalseExpr());
        for (const Stmt* child : s->children())
            traverse(child);
    }
};
}

void registerTracedBranchTailCollisionCheck(ClangTidyCheckFactories& factories)
{
    factories.registerCheck<TracedBranchTailCollisionCheck>("nautilus-traced-branch-tail-collision");
}
}
