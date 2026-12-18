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
#pragma once

/// Helpers shared by the Nautilus clang-tidy checks: which types and conditions Nautilus traces.

#include <clang-tidy/ClangTidyCheck.h>
#include <clang-tidy/ClangTidyModule.h>
#include <clang/AST/ASTContext.h>
#include <clang/AST/Attr.h>
#include <clang/AST/DeclCXX.h>
#include <clang/AST/DeclTemplate.h>
#include <clang/AST/ExprCXX.h>
#include <clang/AST/StmtCXX.h>
#include <clang/ASTMatchers/ASTMatchFinder.h>
#include <llvm/ADT/DenseMap.h>
#include <llvm/ADT/SmallVector.h>

namespace nes::tidy
{
using namespace clang;
using namespace clang::ast_matchers;
using clang::tidy::ClangTidyCheck;
using clang::tidy::ClangTidyCheckFactories;
using clang::tidy::ClangTidyContext;
using clang::tidy::ClangTidyOptions;

void registerJumpOverTracedDestructorCheck(ClangTidyCheckFactories& factories);
void registerLoopWithoutStaticIterationCheck(ClangTidyCheckFactories& factories);
void registerTracedBranchReturnsCheck(ClangTidyCheckFactories& factories);
void registerTracedBranchTailCollisionCheck(ClangTidyCheckFactories& factories);

namespace detail
{

/// Where control goes after a jump, or after the normal end of a scope
struct Destination
{
    enum class Kind
    {
        NextIteration, /// the increment/condition of Loop
        AfterStatement, /// the statement after Loop (a loop or switch)
        FunctionExit,
        Elsewhere, /// any other place; never equal to a jump destination
    };
    Kind kind = Kind::Elsewhere;
    const Stmt* statement = nullptr;

    bool operator==(const Destination& other) const
    {
        return kind != Kind::Elsewhere && kind == other.kind && statement == other.statement;
    }
};

inline bool isLoop(const Stmt* s)
{
    return isa<ForStmt, WhileStmt, DoStmt, CXXForRangeStmt>(s);
}

inline const Stmt* getBody(const Stmt* s)
{
    if (const auto* f = dyn_cast<ForStmt>(s))
        return f->getBody();
    if (const auto* w = dyn_cast<WhileStmt>(s))
        return w->getBody();
    if (const auto* d = dyn_cast<DoStmt>(s))
        return d->getBody();
    if (const auto* r = dyn_cast<CXXForRangeStmt>(s))
        return r->getBody();
    if (const auto* sw = dyn_cast<SwitchStmt>(s))
        return sw->getBody();
    return nullptr;
}

inline bool isInNamespace(const Decl* d, StringRef name)
{
    for (const DeclContext* ctx = d->getDeclContext(); ctx != nullptr; ctx = ctx->getParent())
    {
        if (const auto* ns = dyn_cast<NamespaceDecl>(ctx); ns != nullptr && !ns->isInline())
        {
            return ns->getName() == name;
        }
    }
    return false;
}

/// nautilus::val<...>
inline bool isNautilusVal(const CXXRecordDecl* rd)
{
    const auto* spec = dyn_cast<ClassTemplateSpecializationDecl>(rd);
    return spec != nullptr && spec->getName() == "val" && isInNamespace(spec, "nautilus");
}

inline bool isNautilusValType(QualType type)
{
    if (type.isNull())
        return false;
    type = type.getNonReferenceType().getCanonicalType();
    const auto* rd = type->getAsCXXRecordDecl();
    return rd != nullptr && isNautilusVal(rd);
}

/// Type questions shared by the checks; one instance per check, as the cache holds declarations of one translation unit
class TypeQueries
{
public:
    /// Whether the type is a nautilus::val or a class that holds one (e.g. VarVal, Record). With throughPointers, a pointer or
    /// reference to such a class counts as well (a parameter `Record&` lets the callee trace operations on it).
    bool containsVal(QualType type, bool throughPointers = false)
    {
        if (type.isNull())
            return false;
        if (type->isReferenceType())
        {
            if (!throughPointers)
                return false;
            type = type.getNonReferenceType();
        }
        while (type->isPointerType())
        {
            if (!throughPointers)
                return false;
            type = type->getPointeeType();
        }
        type = type.getCanonicalType();
        const auto* rd = type->getAsCXXRecordDecl();
        if (rd == nullptr || (rd = rd->getDefinition()) == nullptr)
            return false;
        if (rd->isLambda())
            return false; /// a closure is code to be traced later, not traced state
        if (isNautilusVal(rd))
            return true;
        if (const auto it = cache.find(rd); it != cache.end())
            return it->second;
        cache[rd] = false;
        bool result = false;
        for (const auto& base : rd->bases())
            result = result || containsVal(base.getType());
        for (const auto* field : rd->fields())
            result = result || containsVal(field->getType());
        cache[rd] = result;
        return result;
    }

    /// Whether branching on the condition is traced, i.e. Nautilus records both outcomes
    bool isTracedCondition(const Expr* cond)
    {
        if (cond == nullptr)
            return false;
        cond = cond->IgnoreParenImpCasts();
        if (containsVal(cond->getType()))
            return true; /// val<bool>, VarVal, ... converted to bool by their operator bool
        /// A conversion operator of a standard library type (std::optional, std::unique_ptr, std::function) tests a plain C++
        /// state, even when the contained object holds vals (`if (not bloomFilter)` on a std::optional<BloomFilterRef>)
        if (const auto* member = dyn_cast<CXXMemberCallExpr>(cond))
            if (isa_and_nonnull<CXXConversionDecl>(member->getMethodDecl()) && !isInNamespace(member->getMethodDecl(), "std")
                && member->getImplicitObjectArgument() != nullptr
                && containsVal(member->getImplicitObjectArgument()->IgnoreParenImpCasts()->getType()))
                return true;
        if (const auto* binary = dyn_cast<BinaryOperator>(cond); binary != nullptr && binary->isLogicalOp())
            return isTracedCondition(binary->getLHS()) || isTracedCondition(binary->getRHS());
        if (const auto* unary = dyn_cast<UnaryOperator>(cond); unary != nullptr && unary->getOpcode() == UO_LNot)
            return isTracedCondition(unary->getSubExpr());
        return false;
    }

private:
    llvm::DenseMap<const CXXRecordDecl*, bool> cache;
};

/// Whether the body of a function calls nautilus::invoke
inline bool callsInvoke(const Stmt* s)
{
    if (s == nullptr)
        return false;
    if (const auto* call = dyn_cast<CallExpr>(s))
        if (const auto* fd = call->getDirectCallee();
            fd != nullptr && fd->getIdentifier() != nullptr && fd->getName() == "invoke" && isInNamespace(fd, "nautilus"))
            return true;
    for (const Stmt* child : s->children())
        if (callsInvoke(child))
            return true;
    return false;
}

}
}
