// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.impala.calcite.rules;

import java.util.ArrayList;
import java.util.List;

import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexExecutor;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexOver;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.ImmutableBitSet;

import com.google.common.collect.ImmutableList;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * EXPERIMENT (-Dimpala.exp.null_reject_eval=true). Turns an outer join below a filter
 * into an inner join (a FULL OUTER JOIN into a LEFT or RIGHT OUTER JOIN) when a
 * conjunct of the filter rejects the rows that the join null-extends.
 *
 * Calcite's FilterJoinRule decides null rejection with Strong, which does not know
 * functions such as COALESCE (an Impala operator of kind OTHER here), so a filter like
 * 'coalesce(r.x, 0) > 0' above 'l LEFT JOIN r' keeps the outer join. This rule decides
 * it by evaluation instead:
 * - The conjunct must reference only columns of the null-extended side (at least one),
 *   so that its value on a null-extended row does not depend on the preserved side:
 *   all of its inputs are NULL there.
 * - Every input reference is replaced by a NULL literal and the resulting constant
 *   expression is folded with the given RexExecutor (in Impala, ImpalaRexExecutor,
 *   which evaluates it in the backend like the runtime does).
 * - Only a fully folded result that is the literal FALSE or NULL counts. Anything else
 *   (a call left unfolded, e.g. a non-deterministic function, or an error during
 *   folding) keeps the outer join.
 * - Conjuncts with sub-queries, windowed aggregates, correlation variables, dynamic
 *   parameters or non-deterministic / dynamic operators are not considered.
 * A filter conjunct that is not TRUE on every null-extended row removes all of them, so
 * the outer join and the inner join give the same result below the filter. The filter
 * itself stays on top; FILTER_INTO_JOIN pushes it down afterwards.
 *
 * The rule runs before FILTER_INTO_JOIN in the same rule collections. If the join type
 * changes, the join's output types can become NOT NULL; like FilterJoinRule, a cast
 * projection restores the original row type.
 */
public class ImpalaOuterJoinNullRejectRule extends RelOptRule {
  protected static final Logger LOG =
      LoggerFactory.getLogger(ImpalaOuterJoinNullRejectRule.class.getName());

  private final RexExecutor executor_;

  public ImpalaOuterJoinNullRejectRule(RexExecutor executor) {
    super(operand(Filter.class, operand(Join.class, any())),
        ImpalaCoreRules.LOGICAL_BUILDER_NO_SIMPLIFY, "ImpalaOuterJoinNullRejectRule");
    executor_ = executor;
  }

  @Override
  public void onMatch(RelOptRuleCall call) {
    final Filter filter = call.rel(0);
    final Join join = call.rel(1);
    final JoinRelType joinType = join.getJoinType();
    if (joinType != JoinRelType.LEFT && joinType != JoinRelType.RIGHT
        && joinType != JoinRelType.FULL) {
      return;
    }
    if (!join.getSystemFieldList().isEmpty() || !join.getVariablesSet().isEmpty()) {
      return;
    }
    final int numLeft = join.getLeft().getRowType().getFieldCount();
    final int numRight = join.getRight().getRowType().getFieldCount();
    if (join.getRowType().getFieldCount() != numLeft + numRight) return;
    final ImmutableBitSet leftFields = ImmutableBitSet.range(0, numLeft);
    final ImmutableBitSet rightFields = ImmutableBitSet.range(numLeft, numLeft + numRight);
    final RexBuilder rexBuilder = join.getCluster().getRexBuilder();

    boolean nullsOnLeft = joinType == JoinRelType.RIGHT || joinType == JoinRelType.FULL;
    boolean nullsOnRight = joinType == JoinRelType.LEFT || joinType == JoinRelType.FULL;
    for (RexNode conjunct : RelOptUtil.conjunctions(filter.getCondition())) {
      if (nullsOnRight && rejectsNullSide(conjunct, rightFields, rexBuilder, executor_)) {
        nullsOnRight = false;
      }
      if (nullsOnLeft && rejectsNullSide(conjunct, leftFields, rexBuilder, executor_)) {
        nullsOnLeft = false;
      }
      if (!nullsOnLeft && !nullsOnRight) break;
    }
    final JoinRelType newType = nullsOnLeft
        ? (nullsOnRight ? JoinRelType.FULL : JoinRelType.RIGHT)
        : (nullsOnRight ? JoinRelType.LEFT : JoinRelType.INNER);
    if (newType == joinType) return;

    final Join newJoin = join.copy(join.getTraitSet(), join.getCondition(),
        join.getLeft(), join.getRight(), newType, join.isSemiJoinDone());
    call.getPlanner().onCopy(join, newJoin);
    final RelBuilder relBuilder = call.builder();
    relBuilder.push(newJoin);
    // The fields of the side that is no longer null-extended may now be NOT NULL.
    // Cast them back so that the filter and the parents see the original types.
    relBuilder.convert(join.getRowType(), false);
    final RelNode newInput = relBuilder.build();
    if (!RelOptUtil.areRowTypesEqual(join.getRowType(), newInput.getRowType(), false)) {
      return;
    }
    LOG.debug("Null-rejecting filter turns {} join into {} join", joinType, newType);
    call.transformTo(filter.copy(filter.getTraitSet(), newInput, filter.getCondition()));
  }

  /**
   * Returns true if 'conjunct' is FALSE or NULL on every row whose fields in 'nullSide'
   * are all NULL. Only conjuncts that reference nothing but fields in 'nullSide' are
   * considered; they are evaluated with those fields set to NULL.
   */
  public static boolean rejectsNullSide(RexNode conjunct, ImmutableBitSet nullSide,
      RexBuilder rexBuilder, RexExecutor executor) {
    final ImmutableBitSet refs = RelOptUtil.InputFinder.bits(conjunct);
    if (refs.isEmpty() || !nullSide.contains(refs)) return false;
    if (!isSafeToEvaluate(conjunct)) return false;
    final RexNode withNulls = conjunct.accept(new RexShuttle() {
      @Override
      public RexNode visitInputRef(RexInputRef ref) {
        return rexBuilder.makeNullLiteral(rexBuilder.getTypeFactory()
            .createTypeWithNullability(ref.getType(), true));
      }
    });
    final List<RexNode> reduced = new ArrayList<>();
    try {
      executor.reduce(rexBuilder, ImmutableList.of(withNulls), reduced);
    } catch (RuntimeException e) {
      LOG.debug("Could not evaluate " + withNulls + " for null rejection", e);
      return false;
    }
    return reduced.size() == 1 && isFalseOrNullLiteral(reduced.get(0));
  }

  /**
   * Returns true if 'e' contains only input references, literals and calls of
   * deterministic, non-dynamic operators (no sub-queries, windowed aggregates,
   * correlation variables, field accesses or dynamic parameters).
   */
  private static boolean isSafeToEvaluate(RexNode e) {
    if (e instanceof RexInputRef || e instanceof RexLiteral) return true;
    if (!(e instanceof RexCall) || e instanceof RexOver || e instanceof RexSubQuery) {
      return false;
    }
    final RexCall call = (RexCall) e;
    final SqlOperator op = call.getOperator();
    if (!op.isDeterministic() || op.isDynamicFunction()) return false;
    for (RexNode operand : call.getOperands()) {
      if (!isSafeToEvaluate(operand)) return false;
    }
    return true;
  }

  /**
   * Returns true if 'e' is the literal FALSE or a NULL literal, possibly below casts to
   * BOOLEAN (the executor casts a folded literal back to the nullable type).
   */
  public static boolean isFalseOrNullLiteral(RexNode e) {
    while (e.getKind() == SqlKind.CAST
        && e.getType().getSqlTypeName() == SqlTypeName.BOOLEAN) {
      e = ((RexCall) e).getOperands().get(0);
    }
    if (!(e instanceof RexLiteral)) return false;
    final RexLiteral literal = (RexLiteral) e;
    if (literal.isNull()) return true;
    return literal.getTypeName() == SqlTypeName.BOOLEAN
        && Boolean.FALSE.equals(literal.getValueAs(Boolean.class));
  }
}
