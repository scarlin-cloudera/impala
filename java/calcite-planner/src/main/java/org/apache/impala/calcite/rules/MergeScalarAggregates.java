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

import com.google.common.collect.ImmutableList;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelShuttleImpl;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.ImmutableBitSet;

/**
 * EXPERIMENT (-Dimpala.exp.merge_scalar_aggs): merges scalar aggregates (no GROUP BY)
 * that are cross joined with each other and read the same input, differing only in
 * their filters, into one aggregate over that input. Each merged aggregate gets a
 * CASE WHEN <its own filter> argument; the input is filtered on the common conjuncts
 * AND the OR of the per-aggregate filters. TPC-DS q9, q28 and q88 scan store_sales
 * 5-8 times this way; after the rewrite they scan it once.
 *
 * Only COUNT, SUM, SUM0, AVG, MIN and MAX with at most one argument and no FILTER
 * clause qualify: they ignore NULLs, so CASE WHEN p THEN x END gives the same result
 * as filtering on p, including on empty input.
 */
public class MergeScalarAggregates extends RelShuttleImpl {
  private final RexBuilder rexBuilder_;

  private MergeScalarAggregates(RexBuilder rexBuilder) {
    rexBuilder_ = rexBuilder;
  }

  public static RelNode apply(RelNode root) {
    return root.accept(new MergeScalarAggregates(root.getCluster().getRexBuilder()));
  }

  @Override
  public RelNode visit(LogicalJoin join) {
    if (!isCrossJoin(join)) return super.visit(join);
    List<RelNode> leaves = new ArrayList<>();
    flatten(join, leaves);
    boolean childChanged = false;
    for (int i = 0; i < leaves.size(); ++i) {
      RelNode visited = leaves.get(i).accept(this);
      if (visited != leaves.get(i)) childChanged = true;
      leaves.set(i, visited);
    }
    // Group the candidate aggregates by the plan below their filter.
    Map<String, List<Integer>> groups = new LinkedHashMap<>();
    for (int i = 0; i < leaves.size(); ++i) {
      Candidate c = Candidate.of(leaves.get(i));
      if (c == null) continue;
      groups.computeIfAbsent(c.baseKey, k -> new ArrayList<>()).add(i);
    }
    boolean merged = false;
    for (List<Integer> g : groups.values()) if (g.size() > 1) merged = true;
    if (!merged) {
      if (!childChanged) return join;
      return rebuild(join, leaves, new HashMap<>());
    }

    // Each leaf maps to (new leaf index, field offset within it).
    List<RelNode> newLeaves = new ArrayList<>();
    Map<Integer, int[]> leafMap = new HashMap<>();
    Set<Integer> done = new LinkedHashSet<>();
    for (int i = 0; i < leaves.size(); ++i) {
      if (done.contains(i)) continue;
      List<Integer> group = null;
      for (List<Integer> g : groups.values()) {
        if (g.size() > 1 && g.get(0) == i) group = g;
      }
      if (group == null) {
        leafMap.put(i, new int[] {newLeaves.size(), 0});
        newLeaves.add(leaves.get(i));
        done.add(i);
        continue;
      }
      List<Candidate> members = new ArrayList<>();
      for (int idx : group) members.add(Candidate.of(leaves.get(idx)));
      int offset = 0;
      for (int k = 0; k < group.size(); ++k) {
        leafMap.put(group.get(k), new int[] {newLeaves.size(), offset});
        offset += members.get(k).fieldCount();
        done.add(group.get(k));
      }
      newLeaves.add(merge(members));
    }
    return rebuildMapped(join, leaves, newLeaves, leafMap);
  }

  /** A cross join: TRUE condition, INNER, or LEFT with a one-row right input. */
  private static boolean isCrossJoin(LogicalJoin join) {
    if (!join.getCondition().isAlwaysTrue()) return false;
    if (join.getJoinType() == JoinRelType.INNER) return true;
    return join.getJoinType() == JoinRelType.LEFT && isSingleRow(join.getRight());
  }

  /** Returns true if 'rel' always returns exactly one row. */
  private static boolean isSingleRow(RelNode rel) {
    while (rel instanceof LogicalProject) rel = ((LogicalProject) rel).getInput();
    return isScalarAgg(rel);
  }

  private static boolean isScalarAgg(RelNode rel) {
    if (!(rel instanceof LogicalAggregate)) return false;
    LogicalAggregate agg = (LogicalAggregate) rel;
    return agg.getGroupSet().isEmpty() && agg.getGroupSets().size() == 1;
  }

  private static void flatten(RelNode rel, List<RelNode> leaves) {
    if (rel instanceof LogicalJoin && isCrossJoin((LogicalJoin) rel)) {
      flatten(((LogicalJoin) rel).getLeft(), leaves);
      flatten(((LogicalJoin) rel).getRight(), leaves);
    } else {
      leaves.add(rel);
    }
  }

  /** A scalar aggregate over [Project] [Filter] base. */
  private static class Candidate {
    final LogicalProject top; // may be null; a project over the aggregate
    final LogicalAggregate agg;
    final LogicalProject project; // may be null
    final RexNode condition; // may be null
    final RelNode base;
    final String baseKey;

    Candidate(LogicalProject top, LogicalAggregate agg, LogicalProject project,
        RexNode condition, RelNode base) {
      this.top = top;
      this.agg = agg;
      this.project = project;
      this.condition = condition;
      this.base = base;
      this.baseKey = RelOptUtil.toString(base);
    }

    int fieldCount() {
      return top != null ? top.getProjects().size() : agg.getAggCallList().size();
    }

    static Candidate of(RelNode rel) {
      LogicalProject top = null;
      if (rel instanceof LogicalProject && isScalarAgg(((LogicalProject) rel).getInput())) {
        top = (LogicalProject) rel;
        for (RexNode e : top.getProjects()) {
          if (!RexUtil.isDeterministic(e)) return null;
        }
        rel = top.getInput();
      }
      if (!isScalarAgg(rel)) return null;
      LogicalAggregate agg = (LogicalAggregate) rel;
      for (AggregateCall call : agg.getAggCallList()) {
        if (call.filterArg >= 0 || call.getArgList().size() > 1) return null;
        SqlKind kind = call.getAggregation().getKind();
        if (kind != SqlKind.COUNT && kind != SqlKind.SUM && kind != SqlKind.SUM0
            && kind != SqlKind.AVG && kind != SqlKind.MIN && kind != SqlKind.MAX) {
          return null;
        }
        if (kind != SqlKind.COUNT && call.getArgList().isEmpty()) return null;
      }
      RelNode in = agg.getInput();
      LogicalProject project = null;
      if (in instanceof LogicalProject) {
        project = (LogicalProject) in;
        if (org.apache.calcite.rex.RexOver.containsOver(project.getProjects(), null)) {
          return null;
        }
        for (RexNode e : project.getProjects()) {
          if (!RexUtil.isDeterministic(e)) return null;
        }
        in = project.getInput();
      }
      RexNode condition = null;
      if (in instanceof LogicalFilter) {
        condition = ((LogicalFilter) in).getCondition();
        if (!RexUtil.isDeterministic(condition) || RexUtil.containsCorrelation(condition)) {
          return null;
        }
        in = ((LogicalFilter) in).getInput();
      }
      if (agg.getAggCallList().isEmpty()) return null;
      return new Candidate(top, agg, project, condition, in);
    }
  }

  private RelNode merge(List<Candidate> members) {
    RelNode base = members.get(0).base;
    // Common conjuncts and the per-member rest.
    List<List<RexNode>> conjuncts = new ArrayList<>();
    for (Candidate m : members) {
      conjuncts.add(m.condition == null
          ? ImmutableList.of() : RelOptUtil.conjunctions(m.condition));
    }
    List<RexNode> common = new ArrayList<>();
    for (RexNode c : conjuncts.get(0)) {
      boolean inAll = true;
      for (List<RexNode> l : conjuncts) inAll &= containsDigest(l, c);
      if (inAll && !containsDigest(common, c)) common.add(c);
    }
    List<RexNode> specific = new ArrayList<>();
    boolean anyUnfiltered = false;
    for (List<RexNode> l : conjuncts) {
      List<RexNode> rest = new ArrayList<>();
      for (RexNode c : l) if (!containsDigest(common, c)) rest.add(c);
      RexNode s = RexUtil.composeConjunction(rexBuilder_, rest);
      if (s.isAlwaysTrue()) anyUnfiltered = true;
      specific.add(s);
    }
    List<RexNode> filterConjuncts = new ArrayList<>(common);
    if (!anyUnfiltered) {
      // Ranges that every member restricts the same column with: their hull is a plain
      // conjunct the scan can evaluate (and prune on) before the OR.
      filterConjuncts.addAll(hullRanges(conjuncts, common));
      filterConjuncts.add(RexUtil.composeDisjunction(rexBuilder_, specific));
    }
    RelNode filtered = base;
    if (!filterConjuncts.isEmpty()) {
      filtered = LogicalFilter.create(base,
          RexUtil.composeConjunction(rexBuilder_, filterConjuncts));
    }

    // Project the conditional aggregate arguments.
    List<RexNode> exprs = new ArrayList<>();
    List<String> names = new ArrayList<>();
    Map<String, Integer> exprIndex = new HashMap<>();
    List<AggregateCall> calls = new ArrayList<>();
    for (int i = 0; i < members.size(); ++i) {
      Candidate m = members.get(i);
      RexNode s = specific.get(i);
      for (AggregateCall call : m.agg.getAggCallList()) {
        RexNode arg;
        if (call.getArgList().isEmpty()) {
          if (s.isAlwaysTrue()) {
            calls.add(call);
            continue;
          }
          arg = rexBuilder_.makeExactLiteral(java.math.BigDecimal.ONE,
              rexBuilder_.getTypeFactory().createSqlType(SqlTypeName.INTEGER));
        } else {
          int a = call.getArgList().get(0);
          arg = m.project == null
              ? rexBuilder_.makeInputRef(base, a) : m.project.getProjects().get(a);
        }
        if (!s.isAlwaysTrue()) {
          RelDataType nullable = rexBuilder_.getTypeFactory()
              .createTypeWithNullability(arg.getType(), true);
          arg = rexBuilder_.makeCall(nullable, SqlStdOperatorTable.CASE,
              ImmutableList.of(s, arg, rexBuilder_.makeNullLiteral(nullable)));
        }
        String key = arg.toString();
        Integer idx = exprIndex.get(key);
        if (idx == null) {
          idx = exprs.size();
          exprIndex.put(key, idx);
          exprs.add(arg);
          names.add("$msa" + idx);
        }
        calls.add(AggregateCall.create(call.getParserPosition(), call.getAggregation(),
            call.isDistinct(), call.isApproximate(), call.ignoreNulls(),
            call.rexList, ImmutableList.of(idx), -1, call.distinctKeys,
            call.getCollation(), call.getType(), call.getName()));
      }
    }
    if (exprs.isEmpty()) {
      // Only unconditional COUNT(*) calls: keep one column so the project is valid.
      exprs.add(rexBuilder_.makeLiteral(true));
      names.add("$msa0");
    }
    RelNode project = LogicalProject.create(filtered, ImmutableList.of(), exprs, names,
        com.google.common.collect.ImmutableSet.of());
    RelNode merged = LogicalAggregate.create(project, ImmutableList.of(),
        ImmutableBitSet.of(), null, calls);
    boolean anyTop = false;
    for (Candidate m : members) anyTop |= m.top != null;
    if (!anyTop) return merged;
    // Re-apply each member's project over its slice of the merged aggregate.
    List<RexNode> topExprs = new ArrayList<>();
    List<String> topNames = new ArrayList<>();
    int aggOffset = 0;
    for (Candidate m : members) {
      if (m.top != null) {
        for (int i = 0; i < m.top.getProjects().size(); ++i) {
          topExprs.add(RexUtil.shift(m.top.getProjects().get(i), aggOffset));
          topNames.add("$msat" + topNames.size());
        }
      } else {
        for (int i = 0; i < m.agg.getAggCallList().size(); ++i) {
          topExprs.add(rexBuilder_.makeInputRef(merged, aggOffset + i));
          topNames.add("$msat" + topNames.size());
        }
      }
      aggOffset += m.agg.getAggCallList().size();
    }
    return LogicalProject.create(merged, ImmutableList.of(), topExprs, topNames,
        com.google.common.collect.ImmutableSet.of());
  }

  /**
   * For each input column that every member compares with a lower and an upper numeric
   * literal bound ('col >= a', 'col <= b'), returns 'col >= min(a)' and 'col <= max(b)'.
   */
  private List<RexNode> hullRanges(List<List<RexNode>> conjuncts, List<RexNode> common) {
    Map<Integer, java.math.BigDecimal> lo = null, hi = null;
    Map<Integer, RexNode> loLit = new HashMap<>(), hiLit = new HashMap<>();
    Map<Integer, RexNode> refs = new HashMap<>();
    for (List<RexNode> l : conjuncts) {
      Map<Integer, java.math.BigDecimal> mlo = new HashMap<>(), mhi = new HashMap<>();
      for (RexNode c : l) {
        if (containsDigest(common, c) || !(c instanceof org.apache.calcite.rex.RexCall)) {
          continue;
        }
        org.apache.calcite.rex.RexCall call = (org.apache.calcite.rex.RexCall) c;
        if (call.getOperands().size() != 2) continue;
        RexNode a = stripCast(call.getOperands().get(0));
        RexNode b = stripCast(call.getOperands().get(1));
        if (!(a instanceof RexInputRef) || !(b instanceof org.apache.calcite.rex.RexLiteral)) {
          continue;
        }
        java.math.BigDecimal v =
            ((org.apache.calcite.rex.RexLiteral) b).getValueAs(java.math.BigDecimal.class);
        if (v == null) continue;
        int col = ((RexInputRef) a).getIndex();
        refs.putIfAbsent(col, call.getOperands().get(0));
        SqlKind k = call.getKind();
        if (k == SqlKind.GREATER_THAN_OR_EQUAL || k == SqlKind.GREATER_THAN) {
          if (!mlo.containsKey(col) || v.compareTo(mlo.get(col)) < 0) {
            mlo.put(col, v);
            loLit.putIfAbsent(col, call.getOperands().get(1));
          }
        } else if (k == SqlKind.LESS_THAN_OR_EQUAL || k == SqlKind.LESS_THAN) {
          if (!mhi.containsKey(col) || v.compareTo(mhi.get(col)) > 0) {
            mhi.put(col, v);
            hiLit.putIfAbsent(col, call.getOperands().get(1));
          }
        }
      }
      lo = intersectMin(lo, mlo);
      hi = intersectMax(hi, mhi);
    }
    List<RexNode> out = new ArrayList<>();
    if (lo == null || hi == null) return out;
    for (Map.Entry<Integer, java.math.BigDecimal> e : lo.entrySet()) {
      int col = e.getKey();
      if (!hi.containsKey(col)) continue;
      RexNode ref = refs.get(col);
      RelDataType t = ref.getType();
      out.add(rexBuilder_.makeCall(SqlStdOperatorTable.GREATER_THAN_OR_EQUAL, ref,
          rexBuilder_.makeLiteral(e.getValue(), t)));
      out.add(rexBuilder_.makeCall(SqlStdOperatorTable.LESS_THAN_OR_EQUAL, ref,
          rexBuilder_.makeLiteral(hi.get(col), t)));
    }
    return out;
  }

  private static RexNode stripCast(RexNode e) {
    while (e.getKind() == SqlKind.CAST) e = ((org.apache.calcite.rex.RexCall) e).getOperands().get(0);
    return e;
  }

  private static Map<Integer, java.math.BigDecimal> intersectMin(
      Map<Integer, java.math.BigDecimal> acc, Map<Integer, java.math.BigDecimal> m) {
    if (acc == null) return new HashMap<>(m);
    Map<Integer, java.math.BigDecimal> out = new HashMap<>();
    for (Map.Entry<Integer, java.math.BigDecimal> e : acc.entrySet()) {
      java.math.BigDecimal v = m.get(e.getKey());
      if (v != null) out.put(e.getKey(), v.min(e.getValue()));
    }
    return out;
  }

  private static Map<Integer, java.math.BigDecimal> intersectMax(
      Map<Integer, java.math.BigDecimal> acc, Map<Integer, java.math.BigDecimal> m) {
    if (acc == null) return new HashMap<>(m);
    Map<Integer, java.math.BigDecimal> out = new HashMap<>();
    for (Map.Entry<Integer, java.math.BigDecimal> e : acc.entrySet()) {
      java.math.BigDecimal v = m.get(e.getKey());
      if (v != null) out.put(e.getKey(), v.max(e.getValue()));
    }
    return out;
  }

  private static boolean containsDigest(List<RexNode> list, RexNode e) {
    String d = e.toString();
    for (RexNode x : list) if (x.toString().equals(d)) return true;
    return false;
  }

  /** Rebuilds the cross join from (possibly rewritten) leaves without merging. */
  private RelNode rebuild(LogicalJoin join, List<RelNode> leaves,
      Map<Integer, int[]> unused) {
    Map<Integer, int[]> identity = new HashMap<>();
    for (int i = 0; i < leaves.size(); ++i) identity.put(i, new int[] {i, 0});
    return rebuildMapped(join, leaves, leaves, identity);
  }

  private RelNode rebuildMapped(LogicalJoin join, List<RelNode> oldLeaves,
      List<RelNode> newLeaves, Map<Integer, int[]> leafMap) {
    RelNode cur = newLeaves.get(0);
    List<Integer> starts = new ArrayList<>();
    starts.add(0);
    int width = cur.getRowType().getFieldCount();
    for (int i = 1; i < newLeaves.size(); ++i) {
      starts.add(width);
      width += newLeaves.get(i).getRowType().getFieldCount();
      cur = LogicalJoin.create(cur, newLeaves.get(i), ImmutableList.of(),
          rexBuilder_.makeLiteral(true), com.google.common.collect.ImmutableSet.of(),
          JoinRelType.INNER);
    }
    // Restore the original field order and types.
    List<RelDataTypeField> outFields = join.getRowType().getFieldList();
    List<RexNode> exprs = new ArrayList<>();
    List<String> names = new ArrayList<>();
    int pos = 0;
    for (int i = 0; i < oldLeaves.size(); ++i) {
      int[] m = leafMap.get(i);
      int n = oldLeaves.get(i).getRowType().getFieldCount();
      for (int f = 0; f < n; ++f, ++pos) {
        RexNode ref = new RexInputRef(starts.get(m[0]) + m[1] + f,
            cur.getRowType().getFieldList().get(starts.get(m[0]) + m[1] + f).getType());
        RelDataType want = outFields.get(pos).getType();
        if (!ref.getType().equals(want)) ref = rexBuilder_.makeCast(want, ref, true);
        exprs.add(ref);
        names.add(outFields.get(pos).getName());
      }
    }
    return LogicalProject.create(cur, ImmutableList.of(), exprs, names,
        com.google.common.collect.ImmutableSet.of());
  }
}
