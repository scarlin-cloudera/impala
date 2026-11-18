/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.impala.calcite.schema;

import java.util.List;

import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.calcite.util.Pair;
import org.apache.impala.calcite.schema.JoinEqualityConjunctions.EqualityConjunction;
import org.apache.impala.planner.JoinNode;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * JoinRelationInfo contains metadata information about the Join RelNode.
 * It calculates row counts based on the conditions in the join and is used
 * at join ordering optimization time.
 */
public class JoinRelationInfo {

  protected static final Logger LOG =
      LoggerFactory.getLogger(JoinRelationInfo.class.getName());

  private final JoinEqualityConjunctions equalityConjunctions_;

  private final RexNode nonEqualityConjunction_;

  private final Double DISTINCT_PERCENTAGE = (1.0 - JoinNode.FK_PK_MAX_STATS_DELTA_PERC);

  private final Join join_;

  private final RelMetadataQuery mq_;

  public JoinRelationInfo(Join join, RexBuilder rexBuilder, RelMetadataQuery mq) {
    List<RexNode> conjunctions = RelOptUtil.conjunctions(join.getCondition());
    join_ = join;
    mq_ = mq;
    ImmutableList.Builder<EqualityConjunction> equalityConjBuilder =
        ImmutableList.builder();
    ImmutableList.Builder<RexNode> nonEqualityConjBuilder = ImmutableList.builder();
    EqualityConjunction foundConj = null;
    for (RexNode conjunction : conjunctions) {
      EqualityConjunction equalityConj = createEqualityConjunction(join, conjunction, mq);
      if (equalityConj != null) {
        equalityConjBuilder.add(equalityConj);
      } else {
        nonEqualityConjBuilder.add(conjunction);
      }
    }

    equalityConjunctions_ =
        new JoinEqualityConjunctions(equalityConjBuilder.build(), join, mq);
    List<RexNode> nonEqualityConjs = nonEqualityConjBuilder.build();

    nonEqualityConjunction_ = nonEqualityConjs.size() > 0
        ? RexUtil.composeConjunction(rexBuilder, nonEqualityConjs)
        : null;
  }

  public boolean hasEqualityConjunctions() {
    // if there are no equality conjunctions, just use the Calcite
    // default row count method.
    return equalityConjunctions_.isNotEmpty();
  }

  public boolean useDefaultRowCount() {
    // if there are no equality conjunctions, just use the Calcite
    // default row count method.
    return equalityConjunctions_.isEmpty();
  }

  public Double getRowCount() {
    Preconditions.checkState(equalityConjunctions_.isNotEmpty());
    return equalityConjunctions_.getRowCount();
  }

  /**
   * If there is an outer join, return the number of rows that are unmatched with the
   * outer join side that will produce nulls on that side.  Inner joins do not have
   * unmatched rows. Full joins have unmatched rows on both sides.
   */
  public double getUnmatchedRowsToOuterJoin(boolean isLeftUnmatchedSide) {
    if (equalityConjunctions_.isEmpty()) {
      return 0.0;
    }

    return equalityConjunctions_.getUnmatchedRowsToOuterJoin(isLeftUnmatchedSide);
  }

  private EqualityConjunction createEqualityConjunction(
      Join join, RexNode conjunction, RelMetadataQuery mq) {

    // get all the join input refs...should be one on the left and one on the right.
    Pair<Integer, Integer> joinCols = getJoinInputRefs(join, conjunction);
    if (joinCols == null) {
      return null;
    }

    EqualityConjunction candidate = new EqualityConjunction(join, mq, joinCols);

    // one side didn't have statistics so we can't use this to analyze row counts.
    if (candidate.lhsNumRows_ == null || candidate.rhsNumRows_ == null) {
      return null;
    }

    return candidate;
  }

  /*
   * 1. Join condition must be an Equality Predicate.
   * 2. Both operands must reference one column from different join inputs.
   * 3. If needed flip the columns.
   */
  private static Pair<Integer, Integer> getJoinInputRefs(Join joinRel,
      RexNode joinCond) {

    if (!(joinCond instanceof RexCall)) {
      return null;
    }

    if (((RexCall) joinCond).getOperator() != SqlStdOperatorTable.EQUALS) {
      return null;
    }

    ImmutableBitSet leftCols =
        RelOptUtil.InputFinder.bits(((RexCall) joinCond).getOperands().get(0));
    ImmutableBitSet rightCols =
        RelOptUtil.InputFinder.bits(((RexCall) joinCond).getOperands().get(1));

    // The specialized estimate needs one referenced column in each operand.
    // Compound expressions and constants must use the default estimate instead.
    if (leftCols.cardinality() != 1 || rightCols.cardinality() != 1) {
      return null;
    }

    int nFieldsLeft = joinRel.getLeft().getRowType().getFieldList().size();
    int nFieldsRight = joinRel.getRight().getRowType().getFieldList().size();
    ImmutableBitSet rightFieldsBitSet = ImmutableBitSet.range(nFieldsLeft,
        nFieldsLeft + nFieldsRight);
    /*
     * flip column references if join condition specified in reverse order to
     * join sources.
     */
    if (rightFieldsBitSet.contains(leftCols)) {
      ImmutableBitSet t = leftCols;
      leftCols = rightCols;
      rightCols = t;
    }

    // Each column must belong to a different join input before looking up statistics.
    if (leftCols.nextSetBit(0) >= nFieldsLeft ||
        !rightFieldsBitSet.contains(rightCols)) {
      return null;
    }

    int leftColIdx = leftCols.nextSetBit(0);
    int rightColIdx = rightCols.nextSetBit(0) - + nFieldsLeft;

    return new Pair<Integer, Integer>(leftColIdx, rightColIdx);
  }
}

