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
/// clang-tidy check `nautilus-traced-branch-returns`.
///
/// Nautilus merges two traced paths only when the same traced values are alive on both (AliveVariableHash: value ids with their
/// reference counts). A function that returns a traced value from several `return`s, chosen by a traced condition, leaves each
/// path with a different value id. If the caller keeps the result alive (e.g. a projection keeps every result until the record
/// is written), the paths never merge again: everything after the call is traced once per path, and N such calls give 2^N
/// copies. Assigning one variable on every path and returning it once gives both paths the same id, so they merge after the
/// branch. Returns that only a plain C++ condition separates are fine: each trace contains only one of them.

#include <NautilusTidyUtils.hpp>

namespace nes::tidy
{
using namespace detail;

namespace
{
class TracedBranchReturnsCheck : public ClangTidyCheck
{
public:
    TracedBranchReturnsCheck(StringRef name, ClangTidyContext* context) : ClangTidyCheck(name, context) { }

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
        checkFunction(function->getReturnType(), function->getBody());
    }

private:
    TypeQueries types;

    struct Return
    {
        const ReturnStmt* statement;
        llvm::SmallVector<const Stmt*, 16> path; /// from the function body to the return statement
    };

    /// Collects the returns of one function body; lambda bodies are functions of their own
    void collect(const Stmt* s, llvm::SmallVector<const Stmt*, 16>& path, llvm::SmallVector<Return, 8>& returns)
    {
        if (s == nullptr)
            return;
        if (const auto* lambda = dyn_cast<LambdaExpr>(s))
        {
            checkFunction(lambda->getCallOperator()->getReturnType(), lambda->getBody());
            return;
        }
        path.push_back(s);
        if (const auto* ret = dyn_cast<ReturnStmt>(s))
            returns.push_back({ret, path});
        for (const Stmt* child : s->children())
            collect(child, path, returns);
        path.pop_back();
    }

    /// The condition of a branching statement, if branching on it is traced
    const Expr* tracedCondition(const Stmt* s)
    {
        const Expr* cond = nullptr;
        if (const auto* i = dyn_cast<IfStmt>(s); i != nullptr && !i->isConstexpr())
            cond = i->getCond();
        else if (const auto* sw = dyn_cast<SwitchStmt>(s))
            cond = sw->getCond();
        else if (const auto* f = dyn_cast<ForStmt>(s))
            cond = f->getCond();
        else if (const auto* w = dyn_cast<WhileStmt>(s))
            cond = w->getCond();
        else if (const auto* d = dyn_cast<DoStmt>(s))
            cond = d->getCond();
        else if (const auto* r = dyn_cast<CXXForRangeStmt>(s))
            cond = r->getCond();
        return cond != nullptr && types.isTracedCondition(cond) ? cond : nullptr;
    }

    /// The local variable a return statement returns, if it returns one by name
    static const VarDecl* returnedVariable(const ReturnStmt* ret)
    {
        const Expr* e = ret->getRetValue();
        while (e != nullptr)
        {
            e = e->IgnoreParenImpCasts();
            if (const auto* construct = dyn_cast<CXXConstructExpr>(e); construct != nullptr && construct->getNumArgs() == 1)
                e = construct->getArg(0);
            else if (const auto* temporary = dyn_cast<MaterializeTemporaryExpr>(e))
                e = temporary->getSubExpr();
            else
                break;
        }
        if (const auto* ref = dyn_cast_or_null<DeclRefExpr>(e))
            return dyn_cast<VarDecl>(ref->getDecl());
        return nullptr;
    }

    void checkFunction(QualType returnType, const Stmt* body)
    {
        llvm::SmallVector<const Stmt*, 16> path;
        llvm::SmallVector<Return, 8> returns;
        collect(body, path, returns);
        if (returns.size() < 2 || !types.containsVal(returnType))
            return;

        /// Returning the same variable everywhere leaves the same value alive on every path
        const VarDecl* common = returnedVariable(returns.front().statement);
        bool allSame = common != nullptr;
        for (const auto& r : returns)
            allSame = allSame && returnedVariable(r.statement) == common;
        if (allSame)
            return;

        /// Report a return that a traced branch separates from another return
        for (const auto& r : returns)
        {
            for (size_t k = 0; k + 1 < r.path.size(); ++k)
            {
                const Expr* cond = tracedCondition(r.path[k]);
                if (cond == nullptr)
                    continue;
                const Stmt* branch = r.path[k + 1];
                /// Among the returns this branch separates from r, name the closest one (longest shared path)
                const Return* closest = nullptr;
                size_t closestShared = 0;
                for (const auto& other : returns)
                {
                    if (&other == &r)
                        continue;
                    const bool sameBranch = other.path.size() > k + 1 && other.path[k] == r.path[k] && other.path[k + 1] == branch;
                    if (sameBranch)
                        continue;
                    size_t shared = 0;
                    while (shared < other.path.size() && shared < r.path.size() && other.path[shared] == r.path[shared])
                        ++shared;
                    /// On a tie, prefer a return after the traced branch: that is the path the condition chooses against
                    const bool afterBranch = !(other.statement->getBeginLoc() < r.path[k]->getBeginLoc());
                    const bool closestAfterBranch = closest != nullptr && !(closest->statement->getBeginLoc() < r.path[k]->getBeginLoc());
                    if (closest == nullptr || shared > closestShared || (shared == closestShared && afterBranch && !closestAfterBranch))
                    {
                        closest = &other;
                        closestShared = shared;
                    }
                }
                if (closest != nullptr)
                {
                    const auto& other = *closest;
                    diag(
                        r.statement->getBeginLoc(),
                        "a traced condition chooses between this return and another one that returns a different traced value; "
                        "the paths keep different values alive, so Nautilus cannot merge them and traces everything after the "
                        "call once per path; assign one variable on every path and return it once");
                    diag(cond->getBeginLoc(), "traced condition", DiagnosticIDs::Note);
                    diag(other.statement->getBeginLoc(), "other return", DiagnosticIDs::Note);
                    return; /// one report per function
                }
            }
        }
    }
};
}

void registerTracedBranchReturnsCheck(ClangTidyCheckFactories& factories)
{
    factories.registerCheck<TracedBranchReturnsCheck>("nautilus-traced-branch-returns");
}
}
