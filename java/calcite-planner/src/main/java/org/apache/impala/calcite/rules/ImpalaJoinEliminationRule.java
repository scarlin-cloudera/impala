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
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.logical.LogicalJoin;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.tools.RelBuilder;
import org.apache.hadoop.hive.metastore.api.SQLForeignKey;
import org.apache.hadoop.hive.metastore.api.SQLPrimaryKey;
import org.apache.impala.calcite.schema.CalciteTable;
import org.apache.impala.catalog.FeFsTable;
import org.apache.impala.catalog.FeIcebergTable;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.util.AcidUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * EXPERIMENT (-Dimpala.exp.join_elim=true). Removes an inner join to a dimension table
 * of which only the primary key is used, based on RELY primary and foreign key
 * constraints:
 *
 *   Join(fact, dim, fact.fk = dim.pk)
 *     -> Project(fact fields, fk in place of pk) <- Filter(fk IS NOT NULL) <- fact
 *
 * The rule fires only if all of the following hold:
 * - the join is an INNER join without hints or correlation, and its condition is a
 *   single 'fk = pk' between two input columns of the same integer type;
 * - the dimension input has a single output field, pk, so no other dimension column
 *   is used above the join or in its condition (the field trimmer has removed the
 *   unused ones), and it is a scan of an HDFS (non-Iceberg, non-ACID) table, possibly
 *   below projections and 'pk IS NOT NULL' filters;
 * - that table has a RELY single-column primary key on pk;
 * - the fk values are the values of a column of an HDFS (non-Iceberg) table scan,
 *   passed through unchanged (input refs of projections, filters, sorts, join inputs,
 *   group keys of simple aggregates; outer joins may only make them NULL), and that
 *   table has a RELY single-column foreign key from that column to pk.
 * The foreign key says that every non-NULL fk value has a dimension row, and the
 * primary key that it has only one. So the join returns each fact row with a non-NULL
 * fk exactly once, with pk = fk.
 */
public class ImpalaJoinEliminationRule extends RelOptRule {
  protected static final Logger LOG =
      LoggerFactory.getLogger(ImpalaJoinEliminationRule.class.getName());

  // EXPERIMENT (-Dimpala.exp.join_elim.min_dim_rows=N): only remove joins to
  // dimension tables with at least N rows (by table stats), e.g. to limit the change
  // to customer-sized dimensions.
  private static final long MIN_DIM_ROWS = 0L;

  public static final ImpalaJoinEliminationRule INSTANCE =
      new ImpalaJoinEliminationRule();

  private ImpalaJoinEliminationRule() {
    super(operand(LogicalJoin.class, any()), ImpalaCoreRules.LOGICAL_BUILDER_NO_SIMPLIFY,
        "ImpalaJoinEliminationRule");
  }

  /** A column of the table of a scan. */
  private static class ScanColumn {
    final FeTable table;
    final String colName;

    ScanColumn(FeTable table, String colName) {
      this.table = table;
      this.colName = colName;
    }
  }

  @Override
  public void onMatch(RelOptRuleCall call) {
    final Join join = call.rel(0);
    if (join.getJoinType() != JoinRelType.INNER || !join.getHints().isEmpty()
        || !join.getVariablesSet().isEmpty()) {
      return;
    }
    final RexNode cond = join.getCondition();
    if (!cond.isA(SqlKind.EQUALS)) return;
    final List<RexNode> operands = ((RexCall) cond).getOperands();
    if (operands.size() != 2 || !(operands.get(0) instanceof RexInputRef)
        || !(operands.get(1) instanceof RexInputRef)) {
      return;
    }
    final int numLeft = join.getLeft().getRowType().getFieldCount();
    int leftKey = ((RexInputRef) operands.get(0)).getIndex();
    int rightKey = ((RexInputRef) operands.get(1)).getIndex();
    if (leftKey > rightKey) {
      int tmp = leftKey;
      leftKey = rightKey;
      rightKey = tmp;
    }
    if (leftKey >= numLeft || rightKey < numLeft) return;
    rightKey -= numLeft;

    RelNode result = eliminate(call, join, true, leftKey, rightKey);
    if (result == null) result = eliminate(call, join, false, leftKey, rightKey);
    if (result != null) call.transformTo(result);
  }

  /**
   * Returns the replacement of 'join' if its right input (or left input, if
   * 'dimIsRight' is false) is an eliminable dimension, null otherwise.
   */
  private static RelNode eliminate(RelOptRuleCall call, Join join, boolean dimIsRight,
      int leftKey, int rightKey) {
    final RelNode fact = dimIsRight ? join.getLeft() : join.getRight();
    final RelNode dim = dimIsRight ? join.getRight() : join.getLeft();
    final int factKey = dimIsRight ? leftKey : rightKey;
    final int dimKey = dimIsRight ? rightKey : leftKey;
    if (dim.getRowType().getFieldCount() != 1) return null;

    final RelDataType fkType = fact.getRowType().getFieldList().get(factKey).getType();
    final RelDataType pkType = dim.getRowType().getFieldList().get(dimKey).getType();
    if (!fkType.equals(pkType)
        || !SqlTypeName.INT_TYPES.contains(fkType.getSqlTypeName())) {
      return null;
    }

    final ScanColumn pk = traceDimKey(dim, dimKey);
    if (pk == null) return null;
    if (MIN_DIM_ROWS > 0 && pk.table.getNumRows() < MIN_DIM_ROWS) return null;
    final ScanColumn fk = traceFactKey(fact, factKey);
    if (fk == null) return null;
    try {
      if (!hasRelyPk(pk) || !hasRelyFk(fk, pk)) return null;
    } catch (RuntimeException e) {
      // Constraints could not be loaded. Keep the join.
      LOG.warn("Failed to load constraints for join elimination", e);
      return null;
    }

    final RelBuilder relBuilder = call.builder();
    relBuilder.push(fact);
    relBuilder.filter(relBuilder.getRexBuilder().makeCall(
        SqlStdOperatorTable.IS_NOT_NULL, relBuilder.field(factKey)));
    final int numFact = fact.getRowType().getFieldCount();
    final List<RexNode> projects = new ArrayList<>();
    if (!dimIsRight) projects.add(relBuilder.field(factKey));
    for (int i = 0; i < numFact; ++i) projects.add(relBuilder.field(i));
    if (dimIsRight) projects.add(relBuilder.field(factKey));
    relBuilder.project(projects, join.getRowType().getFieldNames(), true);
    final RelNode result = relBuilder.build();
    if (!RelOptUtil.areRowTypesEqual(join.getRowType(), result.getRowType(), false)) {
      return null;
    }
    LOG.info("Eliminated join to " + pk.table.getFullName() + "." + pk.colName
        + " from " + fk.table.getFullName() + "." + fk.colName);
    return result;
  }

  /**
   * Returns the column of field 'index' of 'rel' if 'rel' is a scan of an HDFS
   * (non-Iceberg, non-ACID) table, possibly below projections and filters with only
   * '<field> IS NOT NULL' conjuncts, and the field is a column of the scan.
   */
  private static ScanColumn traceDimKey(RelNode rel, int index) {
    rel = RelUtil.unwrapRelNode(rel);
    while (true) {
      if (rel instanceof Project) {
        final RexNode e = ((Project) rel).getProjects().get(index);
        if (!(e instanceof RexInputRef)) return null;
        index = ((RexInputRef) e).getIndex();
        rel = RelUtil.unwrapRelNode(((Project) rel).getInput());
      } else if (rel instanceof Filter) {
        for (RexNode c : RelOptUtil.conjunctions(((Filter) rel).getCondition())) {
          if (!c.isA(SqlKind.IS_NOT_NULL)) return null;
          final RexNode op = ((RexCall) c).getOperands().get(0);
          if (!(op instanceof RexInputRef) || ((RexInputRef) op).getIndex() != index) {
            return null;
          }
        }
        rel = RelUtil.unwrapRelNode(((Filter) rel).getInput());
      } else if (rel instanceof TableScan) {
        final ScanColumn col = scanColumn((TableScan) rel, index);
        if (col == null) return null;
        if (col.table.getMetaStoreTable() == null || AcidUtils.isFullAcidTable(
            col.table.getMetaStoreTable().getParameters())) {
          return null;
        }
        return col;
      } else {
        return null;
      }
    }
  }

  /**
   * Returns the column of an HDFS (non-Iceberg) table scan whose values field 'index'
   * of 'rel' returns unchanged, or NULL (from an outer join). Returns null if there is
   * no such column.
   */
  private static ScanColumn traceFactKey(RelNode rel, int index) {
    rel = RelUtil.unwrapRelNode(rel);
    while (true) {
      if (rel instanceof Project) {
        final RexNode e = ((Project) rel).getProjects().get(index);
        if (!(e instanceof RexInputRef)) return null;
        index = ((RexInputRef) e).getIndex();
        rel = ((Project) rel).getInput();
      } else if (rel instanceof Filter) {
        rel = ((Filter) rel).getInput();
      } else if (rel instanceof Sort) {
        rel = ((Sort) rel).getInput();
      } else if (rel instanceof Join) {
        final Join j = (Join) rel;
        switch (j.getJoinType()) {
          case INNER: case LEFT: case RIGHT: case FULL: case SEMI: case ANTI:
            break;
          default:
            return null;
        }
        if (!j.getSystemFieldList().isEmpty()) return null;
        final int numLeft = j.getLeft().getRowType().getFieldCount();
        if (index < numLeft) {
          rel = j.getLeft();
        } else {
          if (!j.getJoinType().projectsRight()) return null;
          index -= numLeft;
          rel = j.getRight();
        }
      } else if (rel instanceof Aggregate) {
        final Aggregate agg = (Aggregate) rel;
        if (agg.getGroupType() != Aggregate.Group.SIMPLE
            || index >= agg.getGroupCount()) {
          return null;
        }
        index = agg.getGroupSet().nth(index);
        rel = agg.getInput();
      } else if (rel instanceof TableScan) {
        return scanColumn((TableScan) rel, index);
      } else {
        return null;
      }
      rel = RelUtil.unwrapRelNode(rel);
    }
  }

  /**
   * Returns column 'index' of 'scan' if it scans an HDFS (non-Iceberg) table, null
   * otherwise.
   */
  private static ScanColumn scanColumn(TableScan scan, int index) {
    final CalciteTable calciteTable = scan.getTable().unwrap(CalciteTable.class);
    if (calciteTable == null) return null;
    final FeTable table = calciteTable.getFeTable();
    if (!(table instanceof FeFsTable) || table instanceof FeIcebergTable) return null;
    if (index < 0 || index >= calciteTable.getColumns().size()) return null;
    return new ScanColumn(table, calciteTable.getColumn(index).getName());
  }

  /** Returns true if 'pk' is the single-column RELY primary key of its table. */
  private static boolean hasRelyPk(ScanColumn pk) {
    final List<SQLPrimaryKey> pks = pk.table.getSqlConstraints().getPrimaryKeys();
    return pks.size() == 1 && pks.get(0).isRely_cstr()
        && pk.colName.equalsIgnoreCase(pks.get(0).getColumn_name());
  }

  /**
   * Returns true if the table of 'fk' has a RELY single-column foreign key constraint
   * from 'fk' to 'pk'.
   */
  private static boolean hasRelyFk(ScanColumn fk, ScanColumn pk) {
    final String pkDb = pk.table.getTableName().getDb();
    final String pkTbl = pk.table.getTableName().getTbl();
    if (pkDb == null || pkTbl == null) return false;
    final List<SQLForeignKey> fks = fk.table.getSqlConstraints().getForeignKeys();
    for (SQLForeignKey c : fks) {
      if (!c.isRely_cstr() || c.getKey_seq() != 1 || c.getFk_name() == null
          || !fk.colName.equalsIgnoreCase(c.getFkcolumn_name())
          || !pk.colName.equalsIgnoreCase(c.getPkcolumn_name())
          || !pkTbl.equalsIgnoreCase(c.getPktable_name())
          || !pkDb.equalsIgnoreCase(c.getPktable_db())) {
        continue;
      }
      // Skip composite foreign keys: other columns of the same constraint.
      boolean composite = false;
      for (SQLForeignKey other : fks) {
        if (other != c && c.getFk_name().equals(other.getFk_name())) composite = true;
      }
      if (!composite) return true;
    }
    return false;
  }
}
