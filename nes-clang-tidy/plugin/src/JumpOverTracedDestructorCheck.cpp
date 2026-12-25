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
/// clang-tidy check `nautilus-jump-over-traced-destructor`.
///
/// Nautilus identifies a traced operation by its snapshot (return-address chain + static values). If two paths reach the same
/// traced operation with the same snapshot, tracing merges them and assumes they continue the same way.
///
/// clang emits the destructors of a scope once and lets a hidden variable (`cleanup.dest`) decide where to continue after
/// them. If a jump (`break`, `return`, ...) leaves a scope that owns a value whose destructor traces an operation, the jump and
/// the normal end of that scope share this destructor call. When they continue to different places, tracing merges them at
/// the destructor and loses one of the continuations, e.g. the back edge of a loop.
///
/// The check reports such jumps. A jump is fine when it continues where the normal end of every scope it leaves continues
/// (e.g. `continue` out of a loop body), or, with IgnoreStaticConditions, when no traced condition decides between the jump and
/// the normal end (then each trace contains only one of the two paths).

#include <NautilusTidyUtils.hpp>

namespace nes::tidy
{
using namespace detail;

namespace
{
class JumpOverTracedDestructorCheck : public ClangTidyCheck
{
public:
    JumpOverTracedDestructorCheck(StringRef name, ClangTidyContext* context)
        : ClangTidyCheck(name, context), ignoreStaticConditions(Options.get("IgnoreStaticConditions", true))
    {
    }

    void storeOptions(ClangTidyOptions::OptionMap& options) override
    {
        Options.store(options, "IgnoreStaticConditions", ignoreStaticConditions);
    }

    bool isLanguageVersionSupported(const LangOptions& lang) const override { return lang.CPlusPlus; }

    void registerMatchers(MatchFinder* finder) override
    {
        /// Lambda bodies are walked as part of their enclosing function
        finder->addMatcher(functionDecl(isDefinition(), unless(cxxMethodDecl(ofClass(cxxRecordDecl(isLambda()))))).bind("function"), this);
    }

    void check(const MatchFinder::MatchResult& result) override;

private:
    bool ignoreStaticConditions;
    TypeQueries types;
    llvm::DenseMap<const CXXRecordDecl*, bool> tracedDestructorCache;
    ASTContext* context = nullptr;

    bool hasTracedDestructor(QualType type);
    bool hasTracedDestructor(const CXXRecordDecl* rd);
    /// Path from the body of the current function (or lambda) to the statement being visited. Walking the body ourselves
    /// instead of asking the ParentMap matters for templates: an instantiation reuses unchanged statements (e.g. `break`) of
    /// the pattern, so such a statement has several parents.
    llvm::SmallVector<const Stmt*, 32> path;

    void traverse(const Stmt* s);
    void checkJump(const Stmt* jump);
    const Stmt* parentStmt(const Stmt* s) const;
    Destination afterStatement(const Stmt* s) const;
};

void JumpOverTracedDestructorCheck::check(const MatchFinder::MatchResult& result)
{
    const auto* function = result.Nodes.getNodeAs<FunctionDecl>("function");
    /// Templates are checked in their instantiations, where all types are known
    if (function->isDependentContext() || function->getBody() == nullptr)
        return;
    context = result.Context;
    path.clear();
    traverse(function->getBody());
}

void JumpOverTracedDestructorCheck::traverse(const Stmt* s)
{
    if (s == nullptr)
        return;
    if (const auto* lambda = dyn_cast<LambdaExpr>(s))
    {
        /// A lambda body is a function of its own: a return leaves the lambda, not the enclosing function
        auto saved = std::move(path);
        path.clear();
        traverse(lambda->getBody());
        path = std::move(saved);
        return;
    }
    path.push_back(s);
    if (isa<BreakStmt, ContinueStmt, ReturnStmt, GotoStmt>(s))
        checkJump(s);
    for (const Stmt* child : s->children())
        traverse(child);
    path.pop_back();
}

const Stmt* JumpOverTracedDestructorCheck::parentStmt(const Stmt* s) const
{
    for (size_t i = path.size(); i-- > 0;)
        if (path[i] == s)
            return i == 0 ? nullptr : path[i - 1]; /// nullptr at a function or lambda boundary
    return nullptr;
}

/// Where control goes when `s` completes normally
Destination JumpOverTracedDestructorCheck::afterStatement(const Stmt* s) const
{
    const Stmt* parent = parentStmt(s);
    if (parent == nullptr || isa<LambdaExpr>(parent))
        return {Destination::Kind::FunctionExit, nullptr};
    if (const auto* compound = dyn_cast<CompoundStmt>(parent))
    {
        if (compound->body_back() == s)
            return afterStatement(compound);
        return {};
    }
    if (isLoop(parent) && getBody(parent) == s)
        return {Destination::Kind::NextIteration, parent};
    if (isa<SwitchStmt>(parent) && getBody(parent) == s)
        return {Destination::Kind::AfterStatement, parent};
    if (isa<IfStmt, CaseStmt, DefaultStmt, LabelStmt, AttributedStmt>(parent))
        return afterStatement(parent);
    return {};
}

bool JumpOverTracedDestructorCheck::hasTracedDestructor(QualType type)
{
    if (type.isNull())
        return false;
    if (type->isReferenceType() || type->isPointerType())
        return false;
    type = type.getCanonicalType();
    while (const auto* array = dyn_cast<ArrayType>(type.getTypePtr()))
        type = array->getElementType().getCanonicalType();
    const auto* rd = type->getAsCXXRecordDecl();
    return rd != nullptr && hasTracedDestructor(rd);
}

bool JumpOverTracedDestructorCheck::hasTracedDestructor(const CXXRecordDecl* rd)
{
    rd = rd->getDefinition();
    if (rd == nullptr)
        return false;
    if (const auto it = tracedDestructorCache.find(rd); it != tracedDestructorCache.end())
        return it->second;
    tracedDestructorCache[rd] = false; /// breaks cycles

    bool traced = false;
    if (isNautilusVal(rd))
    {
        /// val<T> of a class type traces a `destruct` unless T is trivially destructible (val_std.hpp, ~val())
        const auto& args = cast<ClassTemplateSpecializationDecl>(rd)->getTemplateArgs();
        if (args.size() > 0 && args[0].getKind() == TemplateArgument::Type)
        {
            const QualType valueType = args[0].getAsType().getCanonicalType();
            if (const auto* valueRecord = valueType->getAsCXXRecordDecl())
            {
                const auto* definition = valueRecord->getDefinition();
                traced = definition == nullptr || !definition->hasTrivialDestructor();
            }
        }
    }
    else
    {
        for (const auto* annotation : rd->specific_attrs<AnnotateAttr>())
            traced = traced || annotation->getAnnotation() == "nautilus::traced_destructor";
        if (const auto* dtor = rd->getDestructor(); !traced && dtor != nullptr && dtor->isUserProvided())
            traced = callsInvoke(dtor->getBody());
        for (const auto& base : rd->bases())
            traced = traced || hasTracedDestructor(base.getType());
        for (const auto* field : rd->fields())
            traced = traced || hasTracedDestructor(field->getType());
    }
    tracedDestructorCache[rd] = traced;
    return traced;
}

void JumpOverTracedDestructorCheck::checkJump(const Stmt* jump)
{
    /// Find the jump's destination and the statement where its scope walk ends
    Destination destination;
    const Stmt* target = nullptr; /// loop or switch of break/continue
    const char* kind = nullptr;
    if (isa<BreakStmt>(jump))
    {
        kind = "break";
        for (const Stmt* s = parentStmt(jump); s != nullptr && !isa<LambdaExpr>(s); s = parentStmt(s))
            if (isLoop(s) || isa<SwitchStmt>(s))
            {
                target = s;
                break;
            }
        destination = {Destination::Kind::AfterStatement, target};
    }
    else if (isa<ContinueStmt>(jump))
    {
        kind = "continue";
        for (const Stmt* s = parentStmt(jump); s != nullptr && !isa<LambdaExpr>(s); s = parentStmt(s))
            if (isLoop(s))
            {
                target = s;
                break;
            }
        destination = {Destination::Kind::NextIteration, target};
    }
    else if (isa<ReturnStmt>(jump))
    {
        kind = "return";
        destination = {Destination::Kind::FunctionExit, nullptr};
    }
    else
    {
        kind = "goto";
        destination = {}; /// unknown: never equal to a scope's normal end
    }

    /// Walk from the jump to its target. `chain` holds the statements between the jump and the current node.
    llvm::SmallVector<const Stmt*, 16> chain{jump};
    const Stmt* child = jump;
    for (const Stmt* node = parentStmt(jump); node != nullptr && !isa<LambdaExpr>(node); child = node, node = parentStmt(node))
    {
        /// Local variables of `node` that are alive at the jump, with the place where their scope ends normally
        llvm::SmallVector<std::pair<const VarDecl*, Destination>, 4> alive;
        bool scopeBranchesAfterDeclaration = false; /// the node's own condition is evaluated after its variables
        if (const auto* compound = dyn_cast<CompoundStmt>(node))
        {
            const Destination end = afterStatement(compound);
            for (const Stmt* statement : compound->body())
            {
                if (statement == child)
                    break;
                if (const auto* declStmt = dyn_cast<DeclStmt>(statement))
                    for (const Decl* d : declStmt->decls())
                        if (const auto* var = dyn_cast<VarDecl>(d); var != nullptr && var->hasLocalStorage())
                            alive.emplace_back(var, end);
            }
        }
        else if (const auto* ifStmt = dyn_cast<IfStmt>(node); ifStmt != nullptr && child != ifStmt->getInit())
        {
            const Destination end = afterStatement(ifStmt);
            if (const auto* init = dyn_cast_or_null<DeclStmt>(ifStmt->getInit()))
                for (const Decl* d : init->decls())
                    if (const auto* var = dyn_cast<VarDecl>(d))
                        alive.emplace_back(var, end);
            if (const auto* var = ifStmt->getConditionVariable(); var != nullptr && child != ifStmt->getCond())
                alive.emplace_back(var, end);
            scopeBranchesAfterDeclaration = !ifStmt->isConstexpr() && types.isTracedCondition(ifStmt->getCond());
        }
        else if (const auto* forStmt = dyn_cast<ForStmt>(node); forStmt != nullptr && child != forStmt->getInit())
        {
            if (const auto* init = dyn_cast_or_null<DeclStmt>(forStmt->getInit()))
                for (const Decl* d : init->decls())
                    if (const auto* var = dyn_cast<VarDecl>(d))
                        alive.emplace_back(var, Destination{Destination::Kind::AfterStatement, forStmt});
            scopeBranchesAfterDeclaration = types.isTracedCondition(forStmt->getCond());
        }
        else if (const auto* rangeFor = dyn_cast<CXXForRangeStmt>(node); rangeFor != nullptr && child == rangeFor->getBody())
        {
            /// The loop variable lives for one iteration; range, begin and end for the whole loop
            alive.emplace_back(rangeFor->getLoopVariable(), Destination{Destination::Kind::NextIteration, rangeFor});
            for (const Stmt* s : {rangeFor->getRangeStmt(), rangeFor->getBeginStmt(), rangeFor->getEndStmt()})
                if (const auto* declStmt = dyn_cast_or_null<DeclStmt>(s))
                    for (const Decl* d : declStmt->decls())
                        if (const auto* var = dyn_cast<VarDecl>(d))
                            alive.emplace_back(var, Destination{Destination::Kind::AfterStatement, rangeFor});
        }

        for (const auto& [var, end] : alive)
        {
            if (end == destination || !hasTracedDestructor(var->getType()))
                continue;
            if (ignoreStaticConditions)
            {
                /// Only a traced branch between the declaration and the jump puts both paths into one trace
                bool traced = scopeBranchesAfterDeclaration;
                for (const Stmt* s : chain)
                {
                    if (const auto* i = dyn_cast<IfStmt>(s))
                        traced = traced || (!i->isConstexpr() && types.isTracedCondition(i->getCond()));
                    else if (const auto* f = dyn_cast<ForStmt>(s))
                        traced = traced || types.isTracedCondition(f->getCond());
                    else if (const auto* w = dyn_cast<WhileStmt>(s))
                        traced = traced || types.isTracedCondition(w->getCond());
                    else if (const auto* d = dyn_cast<DoStmt>(s))
                        traced = traced || types.isTracedCondition(d->getCond());
                    else if (const auto* sw = dyn_cast<SwitchStmt>(s))
                        traced = traced || types.isTracedCondition(sw->getCond());
                    else if (const auto* r = dyn_cast<CXXForRangeStmt>(s))
                        traced = traced || types.isTracedCondition(r->getCond());
                }
                if (!traced)
                    continue;
            }
            diag(
                jump->getBeginLoc(),
                "'%0' leaves the scope of %1, whose destructor Nautilus traces; tracing merges this exit with the normal end of "
                "the scope, so the compiled code continues on one path only")
                << kind << var;
            diag(
                var->getLocation(),
                "%0 declared here with type %1; end its scope before the jump, or move the exit into the "
                "loop condition",
                DiagnosticIDs::Note)
                << var << var->getType();
            return;
        }

        if (node == target)
            break;
        chain.push_back(node);
    }
}
}

void registerJumpOverTracedDestructorCheck(ClangTidyCheckFactories& factories)
{
    factories.registerCheck<JumpOverTracedDestructorCheck>("nautilus-jump-over-traced-destructor");
}
}
