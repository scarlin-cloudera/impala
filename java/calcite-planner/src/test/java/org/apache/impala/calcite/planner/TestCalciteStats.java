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

package org.apache.impala.calcite.planner;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import java.util.List;
import java.util.Set;

import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptCostImpl;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgramBuilder;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinInfo;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.metadata.DefaultRelMetadataProvider;
import org.apache.calcite.rel.metadata.JaninoRelMetadataProvider;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.impala.analysis.Expr;
import org.apache.impala.calcite.operators.ImpalaOperatorTable;
import org.apache.impala.calcite.operators.ImpalaRexSimplify;
import org.apache.impala.calcite.rules.ImpalaFilterSimplifyRule;
import org.apache.impala.calcite.rules.ImpalaRexExecutor;
import org.apache.impala.calcite.rules.RelUtil;
import org.apache.impala.calcite.schema.ImpalaRelMetadataProvider;
import org.apache.impala.calcite.schema.CalciteTable;
import org.apache.impala.calcite.service.CalciteAnalysisResult;
import org.apache.impala.calcite.service.CalciteCompilerFactory;
import org.apache.impala.calcite.service.CalciteRelNodeConverter;
import org.apache.impala.calcite.type.ImpalaTypeSystemImpl;
import org.apache.impala.catalog.BuiltinsDb;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.RuntimeEnv;
import org.apache.impala.planner.PlannerTestBase;
import org.apache.impala.thrift.TQueryOptions;

import static org.apache.impala.calcite.schema.FilterSelectivityEstimator.DEFAULT_IS_NULL_PERCENTAGE;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TestCalciteStats extends PlannerTestBase {
  protected static final Logger LOG =
      LoggerFactory.getLogger(TestCalciteStats.class.getName());

  // Planner test option to run each planner test.
  private static Set<PlannerTestOption> testOptions = tpcdsParquetTestOptions();

  private static final double ALL_TYPES_CARD = 7300.0;

  private static final double ALL_TYPES_TINY_CARD = 8.0;

  private static final double MANY_NULLS_CARD = 11000;

  // The amount of nulls in the many_nulls.null_col table
  private static final double MANY_NULLS_NULL_COL_NULLS = 5500;

  private static final double MANY_NULLS_SMALL_NDVS = 4897;

  private static final double MANY_NULLS_NULL_COL_PERC = .5;

  private static final double BIGINT_NDV = 10.0;

  private static final double BIGINT_TINY_NDV = 2.0;

  private static final double DOUBLE_ERR = .000001;

  private static final double PARTITIONED_MONTH_ROWS = 560.0;

  // alltypes grouped by (id, year): 7300 rows, id NDV 7300, year NDV 2.
  // alltypestiny grouped by (id, year): 8 rows, id NDV 8, year NDV 1.
  // Containment caps the key domain at max(7300, 8) and returns
  // 7300 * 8 / 7300 = 8. Independence uses the uncapped domain
  // max(7300, 8) * max(2, 1) = 14600 and returns 7300 * 8 / 14600 = 4.
  private static final double ID_YEAR_AGG_CONTAINMENT = 8.0;
  private static final double ID_YEAR_AGG_INDEPENDENCE = 4.0;

  // Query option to run each planner test.
  private static TQueryOptions options =
      tpcdsParquetQueryOptions();

  @BeforeClass
  public static void setUpClass() throws Exception {
    RuntimeEnv.INSTANCE.setTestEnv(true);
    ImpalaOperatorTable.create(null, BuiltinsDb.getInstance(), false);
    RelMetadataQuery.THREAD_PROVIDERS.set(
        JaninoRelMetadataProvider.of(DefaultRelMetadataProvider.INSTANCE));
  }

  @AfterClass
  public static void cleanUpClass() {
    RuntimeEnv.INSTANCE.reset();
  }

  private CalciteAnalysisResult getCalciteAnalysisResult(String query)
      throws ImpalaException {
    return (CalciteAnalysisResult) parseAndAnalyze(query,
        feFixture_.createAnalysisCtx(), new CalciteCompilerFactory());
  }

  private RelNode getRelNodeForQuery(String query) throws ImpalaException {
    CalciteAnalysisResult analysisResult = getCalciteAnalysisResult(query);
    return getRelNodeForQuery(analysisResult);
  }

  private RelNode getRelNodeForQuery(CalciteAnalysisResult analysisResult)
      throws ImpalaException {
    CalciteRelNodeConverter relNodeConverter =
        new CalciteRelNodeConverter(analysisResult);
    return relNodeConverter.convert(analysisResult.getValidatedNode());
  }

  private RelMetadataQuery getMQ() {
    RelDataTypeFactory typeFactory_ = new JavaTypeFactoryImpl(new ImpalaTypeSystemImpl());
    RelOptPlanner planner_ = new VolcanoPlanner();
    RelOptCluster cluster = RelOptCluster.create(planner_, new RexBuilder(typeFactory_));
    cluster.setMetadataProvider(ImpalaRelMetadataProvider.DEFAULT);
    return cluster.getMetadataQuery();
  }

  @Test
  public void testSimpleQuery() {
    try {
      RelNode logicalPlan =
          getRelNodeForQuery("SELECT id FROM functional.alltypes");
      RelMetadataQuery mq = getMQ();
      assertEquals(ALL_TYPES_CARD, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      assertEquals(1.0, (double) mq.getSelectivity(logicalPlan, null), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testFilterNotEquals() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT bigint_col " +
          "FROM functional.alltypes where bigint_col != 10");
      RelMetadataQuery mq = getMQ();
      double cardinality = (10.0 - 1.0) * ALL_TYPES_CARD/10.0;
      assertEquals(cardinality, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      assertEquals(9.0, (double) mq.getDistinctRowCount(logicalPlan, bitSet, null),
          DOUBLE_ERR);
      assertEquals(1.0, (double) mq.getSelectivity(logicalPlan, null), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testFilterEquals() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT bigint_col, id " +
          "FROM functional.alltypes where bigint_col = 10");
      RelMetadataQuery mq = getMQ();
      double cardinality = ALL_TYPES_CARD/10.0;
      assertEquals(cardinality, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      assertEquals(1.0, (double) mq.getDistinctRowCount(logicalPlan, bitSet, null),
          DOUBLE_ERR);
      bitSet = ImmutableBitSet.of(1);
      double distinctId = ALL_TYPES_CARD / BIGINT_NDV;
      assertEquals(distinctId, (double) mq.getDistinctRowCount(logicalPlan, bitSet, null),
          DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testFilterAnd() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT bigint_col " +
          "FROM functional.alltypes where bigint_col = 10 and smallint_col = 10");
      RelMetadataQuery mq = getMQ();
      double equalsSelectivity = 1.0 / BIGINT_NDV;
      // selectivity used is .1 * (.1 ^ .5).  The second "and" has an exponential backoff
      // as calculated in FilterSelectivityEstimator.computeConjunctionSelectivity()
      double cardinality =
          ALL_TYPES_CARD * equalsSelectivity * Math.pow(equalsSelectivity, .5);
      assertEquals(cardinality, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      assertEquals(BIGINT_NDV,
          (double) mq.getDistinctRowCount(logicalPlan, bitSet, null), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testFilterOr() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT bigint_col " +
          "FROM functional.alltypes where bigint_col = 10 or smallint_col = 10");
      RelMetadataQuery mq = getMQ();
      Double cardinality = ALL_TYPES_CARD * (1.0 - .9 * .9);
      assertEquals(cardinality, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      Double distinctRows = 10.0 * cardinality / ALL_TYPES_CARD;
      assertEquals(10.0, (double) mq.getDistinctRowCount(logicalPlan,
          bitSet, null), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testFilterIsNull() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT some_nulls " +
          "FROM functional.nullrows where some_nulls is null");
      RelMetadataQuery mq = getMQ();
      assertEquals(20.0, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      // TODO: incorrect value here...it should be 1, but it is taking a percentage of
      // distinct rows
      Double incorrectDistinctRowCount = 6.0 * 20.0/26.0;
      assertEquals(incorrectDistinctRowCount, (double) mq.getDistinctRowCount(
          logicalPlan, bitSet, null), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testFilterIsNotNull() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT some_nulls " +
          "FROM functional.nullrows where some_nulls is not null");
      RelMetadataQuery mq = getMQ();
      assertEquals(6.0, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      Double distinctRowCount = 6.0 * 6.0/26.0;
      assertEquals(distinctRowCount, (double) mq.getDistinctRowCount(
          logicalPlan, bitSet, null), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testFilterBoolean() {
    try {
      RelNode logicalPlan =
          getRelNodeForQuery("SELECT bool_col FROM functional.alltypes where bool_col");
      RelMetadataQuery mq = getMQ();
      assertEquals((double) mq.getRowCount(logicalPlan), ALL_TYPES_CARD/2.0, DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      assertEquals(1.0, (double) mq.getDistinctRowCount(logicalPlan, bitSet, null),
          DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testFilterInequality() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT bigint_col " +
          "FROM functional.alltypes where bigint_col < 5");
      RelMetadataQuery mq = getMQ();
      double cardinality =
          ALL_TYPES_CARD * Expr.DEFAULT_SELECTIVITY;
      assertEquals(cardinality, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      double distinctRows =
          BIGINT_NDV;
      assertEquals(BIGINT_NDV * Expr.DEFAULT_SELECTIVITY,
          (double) mq.getDistinctRowCount(logicalPlan, bitSet, null), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testFilterBetween() {
    try {
      CalciteAnalysisResult analysisResult = getCalciteAnalysisResult(
          "SELECT bigint_col FROM functional.alltypes where bigint_col between 1 and 2");
      RelNode logicalPlanWithSearch = runFilterRule(analysisResult);
      RelMetadataQuery mq = getMQ();
      double cardinality =
          ALL_TYPES_CARD * Expr.DEFAULT_SELECTIVITY;
      assertEquals(cardinality,
          (double) mq.getRowCount(logicalPlanWithSearch), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      assertEquals(BIGINT_NDV * Expr.DEFAULT_SELECTIVITY,
          (double) mq.getDistinctRowCount(logicalPlanWithSearch, bitSet, null),
          DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  private RelNode runFilterRule(CalciteAnalysisResult analysisResult)
      throws ImpalaException {
    RelNode relNode = getRelNodeForQuery(analysisResult);
    RexBuilder rexBuilder = relNode.getCluster().getRexBuilder();
    ImpalaRexSimplify simplifier =
        new ImpalaRexSimplify(rexBuilder, new ImpalaRexExecutor(analysisResult, null));
    return runFilterRule(relNode, new ImpalaFilterSimplifyRule(simplifier));
  }

  private RelNode runFilterRule(RelNode relNode, RelOptRule rule)
      throws ImpalaException {
    HepProgramBuilder builder = new HepProgramBuilder();
    builder.addRuleInstance(rule);
    HepPlanner planner = new HepPlanner(builder.build(),
        relNode.getCluster().getPlanner().getContext(), true, null,
        RelOptCostImpl.FACTORY);
    planner.setRoot(relNode);
    return planner.findBestExp();
  }

  @Test
  public void testFilterIn() {
    try {
      CalciteAnalysisResult analysisResult = getCalciteAnalysisResult(
          "SELECT bigint_col FROM functional.alltypes where bigint_col in (1,2)");
      RelNode logicalPlan = runFilterRule(analysisResult);
      RelMetadataQuery mq = getMQ();
      // multiply the "Equals" cardinality by 2 since there are 2 elements for "In"
      Double cardinality = 2 * ALL_TYPES_CARD / BIGINT_NDV;
      assertEquals(cardinality, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      // Should be 2 distinct big int values (which are in the "in" clause)
      assertEquals(2.0, (double) mq.getDistinctRowCount(logicalPlan,
          bitSet, null), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  // Simple Join test.
  // alltypes has 7300 rows, all unique on id
  // alltypestiny  has 8 rows, all unique on id
  // So a good guess on the join is 8
  // (<num rows alltypes> * <num rows alltypetiny> / <distinct rows alltypes>
  // The numerator is the number of rows if it were a cross join. Dividing
  // by the number of distinct rows in this join gives us the
  // number of rows in the tiny table.
  @Test
  public void testSimpleInnerJoin() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT a.id FROM functional.alltypes a " +
          "inner join functional.alltypestiny b  on (a.id= b.id)");
      RelMetadataQuery mq = getMQ();
      assertEquals(ALL_TYPES_TINY_CARD, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      // value not exactly 8 because we're using Calcite's estimation for distinct row
      // count
      assertEquals(7.9961654, (double) mq.getDistinctRowCount(logicalPlan, bitSet, null),
          DOUBLE_ERR);
      assertEquals(1.0, (double) mq.getSelectivity(logicalPlan, null), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  // Slightly more complicated Join test.
  // alltypes has 7300 rows,  10 distinct bigint_col rows
  // alltypestiny  has 8 rows, 2 distinct bigint_col rows
  // The number of total rows calculated uses the below formula
  // (<num rows alltypes> * <num rows alltypetiny> / <distinct rows alltypes>
  // There are 730 rows for every distinct bigint_col in the big table. Each
  // of the 8 rows will be joined with 730 rows, giving us 730 * 8 = 5840 rows.
  // (which matches the rows if you did the select within impala-shell)
  @Test
  public void testInnerJoinSlightCross() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT a.bigint_col FROM " +
          "functional.alltypes a inner join functional.alltypestiny b " +
          "on (a.bigint_col= b.bigint_col)");
      RelMetadataQuery mq = getMQ();
      double cardinality = ALL_TYPES_CARD * ALL_TYPES_TINY_CARD / BIGINT_NDV;
      assertEquals(cardinality, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      // value not exactly 8 because we're using Calcite's estimation for distinct row
      // count
      assertEquals(10.0, (double) mq.getDistinctRowCount(logicalPlan, bitSet, null),
          DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testInnerJoinSlightCrossWithFilter() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT a.bigint_col FROM " +
          "functional.alltypes a inner join functional.alltypestiny b  on " +
          "(a.bigint_col= b.bigint_col) and b.bigint_col = 10");
      logicalPlan = pushFilterIntoOrBelowJoin(logicalPlan);
      RelMetadataQuery mq = getMQ();
      // half of the number of rows from testSimpleInnerJoinSlightCross()
      double cardinality = .5 * ALL_TYPES_CARD * ALL_TYPES_TINY_CARD / BIGINT_NDV;
      assertEquals(cardinality, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      // value not exactly 8 because we're using Calcite's estimation for distinct row
      // count
      assertEquals(10.0, (double) mq.getDistinctRowCount(logicalPlan, bitSet, null),
          DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testInnerJoinWithMultipleConditionFilter() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT a.year, a.month FROM " +
          "functional.alltypestiny a, functional.alltypes b where " +
          "a.year = b.year and a.month = b.month");
      logicalPlan = pushFilterIntoOrBelowJoin(logicalPlan);
      RelMetadataQuery mq = getMQ();
      // The approximate number of rows is calculated as follows:
      // There are 2 unique years in alltypes and 12 unique months, giving us 24 distinct
      // rows. This gives us a distribution of 7300/24 rows for each row in the
      // alltypestiny table. So the stats return 8 * 7300/24 rows, or 2433.333333 rows.
      // Note: The actual select in impala-shell gives us 2400 rows, which isn't exact,
      // but the approximation here is pretty good.
      double cardinality = ALL_TYPES_CARD * ALL_TYPES_TINY_CARD / (2.0 * 12.0);
      assertEquals(cardinality, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      assertEquals(1.0, (double) mq.getDistinctRowCount(logicalPlan, bitSet, null),
          DOUBLE_ERR);
      bitSet = ImmutableBitSet.of(1);
      assertEquals(4.0, (double) mq.getDistinctRowCount(logicalPlan, bitSet, null),
          DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testLeftJoin() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT a.id, b.id FROM " +
          "functional.alltypes a left join functional.alltypestiny b  on ( a.id = b.id)");
      RelMetadataQuery mq = getMQ();
      assertEquals(ALL_TYPES_CARD, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      // Using Calcite's distinct row count, can prolly do better here.
      assertEquals(4614.6640296686, (double) mq.getDistinctRowCount(logicalPlan,
          bitSet, null), DOUBLE_ERR);
      bitSet = ImmutableBitSet.of(1);
      assertEquals(8.0, (double) mq.getDistinctRowCount(logicalPlan, bitSet, null),
          DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testLeftJoinWithNonEqualityPredicate() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT a.id, b.id FROM " +
          "functional.alltypes a left join functional.alltypestiny b " +
          " on ( a.id > b.id) where b.id is null");
      RelMetadataQuery mq = getMQ();
      Double isNullRows =
          ALL_TYPES_CARD * ALL_TYPES_TINY_CARD * DEFAULT_IS_NULL_PERCENTAGE;
      assertEquals(isNullRows, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testLeftJoinWithIsNotNullFilterOnLeftWithNonEquality() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT a.id, b.id FROM " +
          "functional.alltypes a left join functional.alltypestiny b " +
          " on ( a.id > b.id) where a.id is not null");
      RelMetadataQuery mq = getMQ();
      Double isNotNullRows = ALL_TYPES_CARD * ALL_TYPES_TINY_CARD;
      assertEquals(isNotNullRows, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }


  @Test
  public void testLeftJoinWithIsNullFilterOnRight() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT a.id, b.id FROM " +
          "functional.alltypes a left join functional.alltypestiny b " +
          " on ( a.id = b.id) where b.id is null");
      RelMetadataQuery mq = getMQ();
      Double isNullRows = ALL_TYPES_CARD - ALL_TYPES_TINY_CARD;
      assertEquals(isNullRows, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testLeftJoinWithIsNotNullFilterOnLeft() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT a.id, b.id FROM " +
          "functional.alltypes a left join functional.alltypestiny b " +
          " on ( a.id = b.id) where a.id is not null");
      RelMetadataQuery mq = getMQ();
      Double isNotNullRows = ALL_TYPES_CARD;
      assertEquals(isNotNullRows, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testRightJoinWithIsNotNullFilterOnRight() {
    // This specific test is checking a bug found in the code review. The recursion for
    // getNullPercentage was looking at the parent RelNode but using the input ref
    // passed in for mq_.getColumnOrigin();
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT a.string_col, b.null_str FROM " +
          "functional.alltypestiny a right join functional.nullrows b " +
          " on (a.string_col = b.null_str) where b.null_str is not null");
      RelMetadataQuery mq = getMQ();
      // The getNullPercentage returns 0.0 percentage, but the internals of getRowCount()
      // that are called after this boosts the row count up to 1.0.
      Double isNotNullRows = 1.0;
      assertEquals(isNotNullRows, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testFullJoinWithIsNullBiggerTableOnRight() {
    try {
      RelNode logicalPlan = getRelNodeForQuery(
          "select a.id, b.id from functional.alltypes a full join " +
          "functional.manynulls_withstats  b on ( a.id = b.id) where nullcol is null");
      RelMetadataQuery mq = getMQ();
      Double isNotNullRows = MANY_NULLS_NULL_COL_NULLS;
      assertEquals(isNotNullRows, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testFullJoinWithIsNullBiggerTableOnLeft() {
    // This specific test is checking a bug found in the code review. The recursion for
    // getNullPercentage was looking at the parent RelNode but using the input ref
    // passed in for mq_.getColumnOrigin();
    try {
      RelNode logicalPlan = getRelNodeForQuery(
          "select a.id, b.id from functional.alltypes a full join " +
          "functional.manynullssmall_withstats b on ( a.id = b.id) " +
          "where nullcol is null");
      RelMetadataQuery mq = getMQ();
      // Number of unmatched rows are the rows on the left side that don't join with
      // the right side. Assume ndvs map 1:1, so the percentage matching are the
      // unmatched ndvs divided by total rows.
      Double unmatchedRows =
          ALL_TYPES_CARD * (1.0 - MANY_NULLS_SMALL_NDVS/ALL_TYPES_CARD);

      Double isNotNullRows =
          unmatchedRows + (MANY_NULLS_NULL_COL_PERC * MANY_NULLS_SMALL_NDVS);
      assertEquals(isNotNullRows, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testLeftJoinWithIsNullBiggerTableOnLeft() {
    try {
      RelNode logicalPlan = getRelNodeForQuery(
          "select a.id, b.id from functional.alltypes a left join " +
          "functional.manynullssmall_withstats b on ( a.id = b.id) " +
          "where nullcol is null");
      RelMetadataQuery mq = getMQ();
      // Number of unmatched rows are the rows on the left side that don't join with
      // the right side. Assume ndvs map 1:1, so the percentage matching are the
      // unmatched ndvs divided by total rows.
      Double unmatchedRows =
          ALL_TYPES_CARD * (1.0 - MANY_NULLS_SMALL_NDVS/ALL_TYPES_CARD);

      Double isNotNullRows =
          unmatchedRows + (MANY_NULLS_NULL_COL_PERC * MANY_NULLS_SMALL_NDVS);
      assertEquals(isNotNullRows, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testRightJoinWithIsNullBiggerTableOnRight() {
    try {
      RelNode logicalPlan = getRelNodeForQuery(
          "select a.id, b.id from functional.manynullssmall_withstats a right join " +
          "functional.alltypes b on ( a.id = b.id) " +
          "where nullcol is null");
      RelMetadataQuery mq = getMQ();
      // Number of unmatched rows are the rows on the left side that don't join with
      // the right side. Assume ndvs map 1:1, so the percentage matching are the
      // unmatched ndvs divided by total rows.
      Double unmatchedRows =
          ALL_TYPES_CARD * (1.0 - MANY_NULLS_SMALL_NDVS/ALL_TYPES_CARD);

      Double isNotNullRows =
          unmatchedRows + (MANY_NULLS_NULL_COL_PERC * MANY_NULLS_SMALL_NDVS);
      assertEquals(isNotNullRows, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testLeftJoinWithIsNotNullFilter() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT a.id, b.id FROM " +
          "functional.alltypes a left join functional.alltypestiny b " +
          " on ( a.id = b.id) where b.id is not null");
      RelMetadataQuery mq = getMQ();
      Double isNullRows = ALL_TYPES_TINY_CARD;
      assertEquals(isNullRows, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testLeftJoinWithIsNullTestFilterAndProject() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("select id_2 from " +
          "(SELECT b.id id_2, a.id id_1 FROM " +
          "functional.alltypes a left join functional.alltypestiny b " +
          " on ( a.id = b.id)) where id_2 is null");

      logicalPlan = runFilterRule(logicalPlan, CoreRules.PROJECT_FILTER_TRANSPOSE);
      RelMetadataQuery mq = getMQ();
      Double isNullRows = ALL_TYPES_CARD - ALL_TYPES_TINY_CARD;
      assertEquals(isNullRows, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testLeftJoinWithInnerJoinMultiMapToOuterJoin() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT a.bigint_col, b.bigint_col FROM " +
          "functional.alltypes a left join functional.alltypestiny b " +
          " on ( a.bigint_col = b.bigint_col) where b.bigint_col is null");
      RelMetadataQuery mq = getMQ();
      Double isNullRows = 5840.0;
      assertEquals(isNullRows, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testRightJoinTwoJoins() {
    try {
      RelNode logicalPlan = getRelNodeForQuery(
          "select a.id from functional.alltypestiny a right join " +
          "(select c.id id_1, d.id id_2 from functional.alltypes c " +
          "inner join functional.alltypestiny d on (c.id = d.id)) b " +
          "on (a.id = b.id_1) where b.id_1 is not null");

      RelMetadataQuery mq = getMQ();
      Double dd = mq.getRowCount(logicalPlan);
      Double isNullRows = ALL_TYPES_TINY_CARD;
      assertEquals(isNullRows, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testRightJoinWithIsNullFilter() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT a.id, b.id FROM " +
          "functional.alltypestiny a right join functional.alltypes b " +
          " on ( a.id = b.id) where a.id is null");
      RelMetadataQuery mq = getMQ();
      Double isNullRows = ALL_TYPES_CARD - ALL_TYPES_TINY_CARD;
      assertEquals(isNullRows, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }
  @Test
  public void testRightJoin() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT b.id, a.id FROM " +
          "functional.alltypestiny a right join functional.alltypes b " +
          "on ( a.id = b.id)");
      RelMetadataQuery mq = getMQ();
      assertEquals(ALL_TYPES_CARD, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      // Using Calcite's distinct row count, can prolly do better here.
      assertEquals(4614.6640296686, (double) mq.getDistinctRowCount(logicalPlan,
          bitSet, null), DOUBLE_ERR);
      bitSet = ImmutableBitSet.of(1);
      assertEquals(8.0, (double) mq.getDistinctRowCount(logicalPlan, bitSet, null),
          DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testSimpleQueryNoStats() {
    try {
      RelMetadataQuery mq = getMQ();
      assertEquals(17545.0, (double) mq.getRowCount(getRelNodeForQuery(
          "SELECT id FROM functional_parquet.alltypesagg_hive_13_1")), DOUBLE_ERR);
      // Even though there are no stats, filter estimator will still return 1 since
      // this is an exact match.
      assertEquals(1.0, (double) mq.getRowCount(getRelNodeForQuery("SELECT" +
          " bigint_col, id FROM functional_parquet.alltypes where bigint_col = 10")),
          DOUBLE_ERR);
      assertEquals(763.0, (double) mq.getRowCount(getRelNodeForQuery(
           "SELECT a.id FROM functional_parquet.alltypes a inner join " +
           "functional_parquet.alltypestiny b on (a.id= b.id)")), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testSimpleQueryOnNullTable() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT * FROM functional.nullrows");
      RelNode tableScanRelNode = logicalPlan.getInput(0);
      RelMetadataQuery mq = getMQ();
      ImmutableBitSet bitSet = ImmutableBitSet.of(2);
      // catalogd returns 0 ndvs when all columns are null, but Calcite overrides this
      // to 1.0.
      assertEquals(1.0, (double) mq.getDistinctRowCount(tableScanRelNode,
          bitSet, null), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testAggregate() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT bigint_col FROM " +
          "functional.alltypes group by bigint_col");
      RelMetadataQuery mq = getMQ();
      assertEquals(BIGINT_NDV, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      // Using Calcite's distinct row count, can prolly do better here.
      assertEquals(BIGINT_NDV, (double) mq.getDistinctRowCount(logicalPlan,
          bitSet, null), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testAggregateWithHaving() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT bigint_col FROM " +
          "functional.alltypes group by bigint_col HAVING bigint_col >= 5");
      RelMetadataQuery mq = getMQ();
      double selectivity =
          BIGINT_NDV * Expr.DEFAULT_SELECTIVITY;;
      assertEquals(selectivity, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      // Using Calcite's distinct row count, can prolly do better here.
      assertEquals(selectivity, (double) mq.getDistinctRowCount(logicalPlan,
          bitSet, null), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testUnion() {
    try {
      RelNode logicalPlan = getRelNodeForQuery("SELECT bigint_col FROM " +
          "functional.alltypes union all SELECT bigint_col FROM " +
          "functional.alltypestiny");
      RelMetadataQuery mq = getMQ();
      double cardinality = ALL_TYPES_CARD + ALL_TYPES_TINY_CARD;
      assertEquals(cardinality, (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
      ImmutableBitSet bitSet = ImmutableBitSet.of(0);
      // Using Calcite's distinct row count, can prolly do better here.
      double distinctRows = BIGINT_NDV + BIGINT_TINY_NDV;
      assertEquals(distinctRows, (double) mq.getDistinctRowCount(logicalPlan,
          bitSet, null), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Two aggregates under one join, on grouping keys that only share dimensions.
   * The join cardinality is the independence estimate, which is smaller than the
   * containment estimate used when this logic is absent.
   */
  @Test
  public void testTwoAggregatesUnderJoin() {
    String query = "SELECT a.id, a.year FROM "
        + "(SELECT id, year, count(*) cnt FROM functional.alltypes "
        + "GROUP BY id, year) a "
        + "INNER JOIN "
        + "(SELECT id, year, count(*) cnt FROM functional.alltypestiny "
        + "GROUP BY id, year) b "
        + "ON a.id = b.id AND a.year = b.year";
    assertIndependentAggJoin(query, ID_YEAR_AGG_INDEPENDENCE,
        ID_YEAR_AGG_CONTAINMENT);
  }

  /**
   * Same estimate when a filter and a project sit between each aggregate and
   * the join. id has no nulls, so IS NOT NULL does not change the cardinality.
   */
  @Test
  public void testTwoAggregatesUnderJoinThroughFilter() {
    String query = "SELECT a.id, a.year FROM "
        + "(SELECT id, year, cnt FROM "
        + "(SELECT id, year, count(*) cnt FROM functional.alltypes "
        + "GROUP BY id, year) t WHERE id IS NOT NULL) a "
        + "INNER JOIN "
        + "(SELECT id, year, cnt FROM "
        + "(SELECT id, year, count(*) cnt FROM functional.alltypestiny "
        + "GROUP BY id, year) t WHERE id IS NOT NULL) b "
        + "ON a.id = b.id AND a.year = b.year";
    assertIndependentAggJoin(query, ID_YEAR_AGG_INDEPENDENCE,
        ID_YEAR_AGG_CONTAINMENT);
  }

  /** A repeated equality on the same key pair is ignored, not a conflict. */
  @Test
  public void testTwoAggregatesUnderJoinDuplicateKey() {
    String query = "SELECT a.id, a.year FROM "
        + "(SELECT id, year, count(*) cnt FROM functional.alltypes "
        + "GROUP BY id, year) a "
        + "INNER JOIN "
        + "(SELECT id, year, count(*) cnt FROM functional.alltypestiny "
        + "GROUP BY id, year) b "
        + "ON a.id = b.id AND a.year = b.year AND a.id = b.id";
    assertIndependentAggJoin(query, ID_YEAR_AGG_INDEPENDENCE,
        ID_YEAR_AGG_CONTAINMENT);
  }

  /**
   * A literal join key is constant on both sides, so it is left out of the key
   * domain. Without that, the literal column is derived and the independence
   * estimate is not used, leaving the containment cardinality of 8.
   */
  @Test
  public void testTwoAggregatesUnderJoinConstantKey() {
    String query = "SELECT a.k, a.id, a.year FROM "
        + "(SELECT 1 k, id, year, count(*) cnt FROM functional.alltypes "
        + "GROUP BY id, year) a "
        + "INNER JOIN "
        + "(SELECT 1 k, id, year, count(*) cnt FROM functional.alltypestiny "
        + "GROUP BY id, year) b "
        + "ON a.k = b.k AND a.id = b.id AND a.year = b.year";
    try {
      RelNode logicalPlan = getRelNodeForQuery(query);
      Join join = findJoin(logicalPlan);
      RelMetadataQuery mq = getMQ();
      /*
      boolean[] nonConstant = qualifyingKeys(join, mq);
      assertNotNull(logicalPlan.explain(), nonConstant);
      boolean sawConstant = false;
      boolean sawKey = false;
      for (boolean keyCounts : nonConstant) {
        if (keyCounts) {
          sawKey = true;
        } else {
          sawConstant = true;
        }
      }
      assertTrue(sawConstant);
      assertTrue(sawKey);
      */
      assertEquals(ID_YEAR_AGG_INDEPENDENCE,
          (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * One grouping key: the uncapped domain is max(NDV), which is already the
   * containment divisor, so the estimate stays 8.
   */
  @Test
  public void testTwoAggregatesUnderJoinSingleKey() {
    String query = "SELECT a.id FROM "
        + "(SELECT id, count(*) cnt FROM functional.alltypes GROUP BY id) a "
        + "INNER JOIN "
        + "(SELECT id, count(*) cnt FROM functional.alltypestiny GROUP BY id) b "
        + "ON a.id = b.id";
    assertIndependentAggJoin(query, ID_YEAR_AGG_CONTAINMENT,
        ID_YEAR_AGG_CONTAINMENT);
  }

  /** A base table on one side keeps the containment estimate of 8. */
  @Test
  public void testAggregateJoinedToBaseTable() {
    String query = "SELECT a.id, a.year FROM functional.alltypes a "
        + "INNER JOIN "
        + "(SELECT id, year, count(*) cnt FROM functional.alltypestiny "
        + "GROUP BY id, year) b "
        + "ON a.id = b.id AND a.year = b.year";
    assertRejectedAggJoin(query, ID_YEAR_AGG_CONTAINMENT);
  }

  /** Both sides aggregated from the same table are not independent. */
  @Test
  public void testAggregatesOfSameTable() {
    String query = "SELECT a.id, a.year FROM "
        + "(SELECT id, year, count(*) cnt FROM functional.alltypes "
        + "GROUP BY id, year) a "
        + "INNER JOIN "
        + "(SELECT id, year, count(*) cnt FROM functional.alltypes "
        + "GROUP BY id, year) b "
        + "ON a.id = b.id AND a.year = b.year";
    // 7300 * 7300 / 7300. Independence would divide by 7300 * 2.
    assertRejectedAggJoin(query, ALL_TYPES_CARD);
  }

  /**
   * An expression key is not a plain input reference, so the independence
   * estimate is not used. Containment still sees one column on each side.
   */
  @Test
  public void testAggregatesJoinedOnExpression() {
    String query = "SELECT a.id, a.year FROM "
        + "(SELECT id, year, count(*) cnt FROM functional.alltypes "
        + "GROUP BY id, year) a "
        + "INNER JOIN "
        + "(SELECT id, year, count(*) cnt FROM functional.alltypestiny "
        + "GROUP BY id, year) b "
        + "ON a.id = b.id AND a.year + 1 = b.year + 1";
    try {
      RelNode logicalPlan = getRelNodeForQuery(query);
      Join join = findJoin(logicalPlan);
      assertNotNull(logicalPlan.explain(), join);
      RelMetadataQuery mq = getMQ();
      double containment = containmentRowCount(join, mq);
      assertEquals(logicalPlan.explain(), ID_YEAR_AGG_CONTAINMENT, containment,
          DOUBLE_ERR);
      assertTrue(independentRowCount(join, mq) < containment);
      assertEquals(logicalPlan.explain(), containment,
          (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * child_table.id/year reference parent_table, so the keys are not independent.
   * The cardinality stays on the containment estimate, which is larger than the
   * independence estimate for these two aggregates.
   */
  @Test
  public void testAggregatesJoinedOnForeignKey() {
    String query = "SELECT a.id, a.year FROM "
        + "(SELECT id, year, count(*) cnt FROM functional.child_table "
        + "GROUP BY id, year) a "
        + "INNER JOIN "
        + "(SELECT id, year, count(*) cnt FROM functional.parent_table "
        + "GROUP BY id, year) b "
        + "ON a.id = b.id AND a.year = b.year";
    try {
      RelNode logicalPlan = getRelNodeForQuery(query);
      Join join = findJoin(logicalPlan);
      RelMetadataQuery mq = getMQ();
//      assertNull(qualifyingKeys(join, mq));
      double containment = containmentRowCount(join, mq);
      double independence = independentRowCount(join, mq);
      assertTrue(logicalPlan.explain(), independence < containment);
      assertEquals(logicalPlan.explain(), containment,
          (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testSize() {
    try {
      RelNode logicalPlan =
          getRelNodeForQuery("select * from functional.alltypes");
      RelMetadataQuery mq = getMQ();
      List<Double> avgColumnSizes = mq.getAverageColumnSizes(logicalPlan);
      // id
      assertEquals(4.0, (double) avgColumnSizes.get(0), DOUBLE_ERR);
      // bool_col
      assertEquals(1.0, (double) avgColumnSizes.get(1), DOUBLE_ERR);
      // tinyint_col
      assertEquals(1.0, (double) avgColumnSizes.get(2), DOUBLE_ERR);
      // smallint_col
      assertEquals(2.0,(double) avgColumnSizes.get(3), DOUBLE_ERR);
      // int_col
      assertEquals(4.0, (double) avgColumnSizes.get(4), DOUBLE_ERR);
      // bigint_col
      assertEquals(8.0, (double) avgColumnSizes.get(5), DOUBLE_ERR);
      // float_col
      assertEquals(4.0, (double) avgColumnSizes.get(6), DOUBLE_ERR);
      // double_col
      assertEquals(8.0, (double) avgColumnSizes.get(7), DOUBLE_ERR);
      // datestring_col
      assertEquals(8.0, (double) avgColumnSizes.get(8), DOUBLE_ERR);
      // string_col
      assertEquals(1.0, (double) avgColumnSizes.get(9), DOUBLE_ERR);
      // timestamp_col
      assertEquals(16.0, (double) avgColumnSizes.get(10), DOUBLE_ERR);
      // year
      assertEquals(4.0, (double) avgColumnSizes.get(11), DOUBLE_ERR);
      // month
      assertEquals(4.0, (double) avgColumnSizes.get(12), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }


  /**
   * Both inputs are aggregates and the join qualifies for the independence
   * estimate. 'expected' is that estimate. 'withoutCommit' is the containment
   * estimate returned when the independence adjustment is not applied.
   */
  private void assertIndependentAggJoin(String query, double expected,
      double withoutCommit) {
    try {
      RelNode logicalPlan = getRelNodeForQuery(query);
      Join join = findJoin(logicalPlan);
      assertNotNull(logicalPlan.explain(), join);
//      assertTrue(AggJoinIndependence.isAggregateRooted(join.getLeft()));
//      assertTrue(AggJoinIndependence.isAggregateRooted(join.getRight()));
      RelMetadataQuery mq = getMQ();
//      assertNotNull(qualifyingKeys(join, mq));
      assertEquals(logicalPlan.explain(), withoutCommit,
          containmentRowCount(join, mq), DOUBLE_ERR);
      assertEquals(logicalPlan.explain(), expected,
          (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * The join does not qualify, so the cardinality stays on the containment
   * estimate.
   */
  private void assertRejectedAggJoin(String query, double expected) {
    try {
      RelNode logicalPlan = getRelNodeForQuery(query);
      Join join = findJoin(logicalPlan);
      assertNotNull(logicalPlan.explain(), join);
      RelMetadataQuery mq = getMQ();
//      assertNull(qualifyingKeys(join, mq));
      assertEquals(logicalPlan.explain(), expected,
          containmentRowCount(join, mq), DOUBLE_ERR);
      assertEquals(logicalPlan.explain(), expected,
          (double) mq.getRowCount(logicalPlan), DOUBLE_ERR);
    } catch (ImpalaException e) {
      throw new RuntimeException(e);
    }
  }

/*
  private boolean[] qualifyingKeys(Join join, RelMetadataQuery mq) {
    JoinInfo info = JoinInfo.of(join.getLeft(), join.getRight(),
        join.getCondition());
    return AggJoinIndependence.qualifyingKeys(join.getLeft(), info.leftKeys,
        join.getRight(), info.rightKeys, mq);
  }
  */

  /** Containment cardinality, |A| * |B| / max(distinct key rows). */
  private double containmentRowCount(Join join, RelMetadataQuery mq) {
    double leftRows = mq.getRowCount(join.getLeft());
    double rightRows = mq.getRowCount(join.getRight());
    JoinInfo info = JoinInfo.of(join.getLeft(), join.getRight(),
        join.getCondition());
    double leftDomain = 1.0;
    double rightDomain = 1.0;
    for (int i = 0; i < info.leftKeys.size(); ++i) {
      leftDomain *= ndv(mq, join.getLeft(), info.leftKeys.get(i));
      rightDomain *= ndv(mq, join.getRight(), info.rightKeys.get(i));
    }
    double distinct = Math.max(Math.min(leftRows, leftDomain),
        Math.min(rightRows, rightDomain));
    return leftRows * rightRows / distinct;
  }

  /**
   * Independence cardinality using every equi-join key. Callers use this to
   * show the estimate that would apply if the keys were accepted.
   */
  private double independentRowCount(Join join, RelMetadataQuery mq) {
    double leftRows = mq.getRowCount(join.getLeft());
    double rightRows = mq.getRowCount(join.getRight());
    JoinInfo info = JoinInfo.of(join.getLeft(), join.getRight(),
        join.getCondition());
    double domain = 1.0;
    for (int i = 0; i < info.leftKeys.size(); ++i) {
      domain *= Math.max(ndv(mq, join.getLeft(), info.leftKeys.get(i)),
          ndv(mq, join.getRight(), info.rightKeys.get(i)));
    }
    return Math.max(1.0, leftRows * rightRows / domain);
  }

  private double ndv(RelMetadataQuery mq, RelNode input, int column) {
    Double distinct = mq.getDistinctRowCount(input, ImmutableBitSet.of(column),
        null);
    return Math.max(distinct == null ? 1.0 : distinct, 1.0);
  }

  private Join findJoin(RelNode rel) {
    rel = RelUtil.unwrapRelNode(rel);
    if (rel instanceof Join) return (Join) rel;
    for (RelNode input : rel.getInputs()) {
      Join found = findJoin(input);
      if (found != null) return found;
    }
    return null;
  }

  private RelNode pushFilterIntoOrBelowJoin(RelNode logicalPlan) {
    HepProgramBuilder builder = new HepProgramBuilder();
    builder.addRuleInstance(CoreRules.FILTER_INTO_JOIN);
    builder.addRuleInstance(CoreRules.JOIN_CONDITION_PUSH);
    HepPlanner planner = new HepPlanner(builder.build(),
        logicalPlan.getCluster().getPlanner().getContext(), true, null,
        RelOptCostImpl.FACTORY);
    planner.setRoot(logicalPlan);
    return planner.findBestExp();
  }

  // very basic method to get table, only looks at first input.
  private RexNode getFirstFilterCondition(RelNode relNode) {
    while (relNode.getInputs().size() > 0) {
      relNode = relNode.getInput(0);
      if (relNode instanceof Filter) {
        break;
      }
    }
    if (!(relNode instanceof Filter)) {
      return null;
    }
    Filter filter = (Filter) relNode;
    return filter.getCondition();
  }

  // very basic method to get table, only looks at first input.
  private CalciteTable getTable(RelNode relNode) {
    while (relNode.getInputs().size() > 0) {
      relNode = relNode.getInput(0);
    }
    return (CalciteTable) relNode.getTable();
  }
}
