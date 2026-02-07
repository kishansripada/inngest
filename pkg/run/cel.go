package run

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	sq "github.com/doug-martin/goqu/v9"
	"github.com/google/cel-go/common/operators"
	"github.com/inngest/expr"
	"github.com/inngest/inngest/pkg/event"
	"github.com/inngest/inngest/pkg/expressions"
	"golang.org/x/sync/errgroup"
)

var (
	eventRegex  = regexp.MustCompile(`^event\..+`)
	outputRegex = regexp.MustCompile(`^output`)

	exprErrorRegex = regexp.MustCompile(`^ERROR: <input>:\d+:\d+:\s+`)
)

type ExprHandlerOpt func(ctx context.Context, h *ExpressionHandler) error
type ExprSQLConverter func(ctx context.Context, n *expr.Node) ([]sq.Expression, error)

func WithExpressionHandlerExpressions(cel []string) ExprHandlerOpt {
	return func(ctx context.Context, h *ExpressionHandler) error {
		if len(cel) == 0 {
			return nil
		}

		return h.add(ctx, cel)
	}
}

func WithExpressionHandlerBlob(exp string, delimiter string) ExprHandlerOpt {
	if delimiter == "" {
		delimiter = "\n"
	}
	cel := strings.Split(exp, delimiter)

	return func(ctx context.Context, h *ExpressionHandler) error {
		if exp == "" || len(cel) == 0 {
			return nil
		}

		return h.add(ctx, cel)
	}
}

func WithExpressionSQLConverter(c ExprSQLConverter) ExprHandlerOpt {
	return func(ctx context.Context, h *ExpressionHandler) error {
		h.SQLConverter = c
		return nil
	}
}

type ExpressionHandler struct {
	EventExprList  []string
	OutputExprList []string
	SQLConverter   ExprSQLConverter
}

func NewExpressionHandler(ctx context.Context, opts ...ExprHandlerOpt) (*ExpressionHandler, error) {
	h := &ExpressionHandler{
		EventExprList:  []string{},
		OutputExprList: []string{},
		SQLConverter:   SQLiteConverter,
	}

	for _, apply := range opts {
		if err := apply(ctx, h); err != nil {
			return nil, err
		}
	}

	return h, nil
}

// add adds the list of CEL strings passed in and store them in the list of expressions.
//
// currently not expecting to use nesting within a string, but if needed, this function
// should change to use recursion for importing the list of expressions instead.
func (h *ExpressionHandler) add(ctx context.Context, cel []string) error {
	parser := expressions.ParserSingleton()

	evtExprs := map[string]bool{}
	outputExprs := map[string]bool{}

	for _, e := range cel {
		// empty string, skip
		for len(e) == 0 {
			continue
		}

		// parse and validate
		tree, err := parser.Parse(ctx, expr.StringExpression(e))
		if err != nil {
			// reformat the error message to be more comprehensive when propagated back to the user
			errs := strings.Split(err.Error(), "\n")
			if len(errs) == 1 {
				return err
			}

			// Only take the first one, the rest is not needed.
			// then remove the prefix `ERROR : <input>:1:\d:` and use the rest of the error body
			msg := exprErrorRegex.ReplaceAllString(errs[0], "")
			return fmt.Errorf("%s\n | %s", msg, e)
		}
		if tree.HasMacros {
			return fmt.Errorf("macros are currently not supported")
		}
		// NOTE: if there are no predicates or AND or OR
		// it means an invalid syntax was used and it couldn't parse anything
		if !tree.Root.HasPredicate() && tree.Root.Ands == nil && tree.Root.Ors == nil {
			return fmt.Errorf("invalid syntax detected")
		}

		h.addToExprList(ctx, []*expr.Node{&tree.Root}, e, evtExprs, outputExprs)
	}

	for evt := range evtExprs {
		h.EventExprList = append(h.EventExprList, evt)
	}

	for output := range outputExprs {
		h.OutputExprList = append(h.OutputExprList, output)
	}

	return nil
}

func (h *ExpressionHandler) addToExprList(
	ctx context.Context,
	nodes []*expr.Node,
	cel string,
	evtDedup map[string]bool,
	outputDedup map[string]bool,
) {
	for _, n := range nodes {
		if n.HasPredicate() {
			switch {
			case eventRegex.MatchString(n.Predicate.Ident):
				if _, ok := evtDedup[cel]; !ok {
					evtDedup[cel] = true
				}
			case outputRegex.MatchString(n.Predicate.Ident):
				if _, ok := outputDedup[cel]; !ok {
					outputDedup[cel] = true
				}
			}
		}

		if n.Ands != nil {
			h.addToExprList(ctx, n.Ands, cel, evtDedup, outputDedup)
		}
		if n.Ors != nil {
			h.addToExprList(ctx, n.Ors, cel, evtDedup, outputDedup)
		}
	}
}

func (h *ExpressionHandler) HasFilters() bool {
	return h.HasEventFilters() || h.HasOutputFilters()
}

func (h *ExpressionHandler) HasEventFilters() bool {
	return len(h.EventExprList) > 0
}

func (h *ExpressionHandler) HasOutputFilters() bool {
	return len(h.OutputExprList) > 0
}

func (h *ExpressionHandler) ToSQLFilters(ctx context.Context) ([]sq.Expression, error) {
	filters := []sq.Expression{}
	parser := expressions.ParserSingleton()

	// used to dedup in case there's an expression that is included in both list
	dedup := map[string]bool{}
	exprs := []string{}
	for _, e := range h.EventExprList {
		if _, ok := dedup[e]; !ok {
			dedup[e] = true
			exprs = append(exprs, e)
		}
	}
	for _, e := range h.OutputExprList {
		if _, ok := dedup[e]; !ok {
			dedup[e] = true
			exprs = append(exprs, e)
		}
	}

	for _, exp := range exprs {
		tree, err := parser.Parse(ctx, expr.StringExpression(exp))
		if err != nil {
			return nil, fmt.Errorf("error evaluating event expression '%s': %w", exp, err)
		}

		expFilter, err := h.toSQLFilters(ctx, []*expr.Node{&tree.Root})
		if err != nil {
			return nil, err
		}
		filters = append(filters, expFilter...)
	}

	return filters, nil
}

func (h *ExpressionHandler) MatchEventExpressions(ctx context.Context, evt event.Event) (bool, error) {
	if !h.HasEventFilters() {
		return false, nil
	}

	eg, ctx := errgroup.WithContext(ctx)
	res := make([]bool, len(h.EventExprList))
	data := evt.Map()

	for i, e := range h.EventExprList {
		idx := i
		exp := e

		eg.Go(func() error {
			eval, err := expressions.NewBooleanEvaluator(ctx, exp)
			if err != nil {
				return fmt.Errorf("error initializing expression evaluator for event: %w", err)
			}

			ok, err := eval.Evaluate(ctx, expressions.NewData(map[string]any{"event": data}))
			if err != nil {
				// if there's an error, it likely means the data being matched is not of the same structure
				// map[string]any vs int64
				res[idx] = false
				return nil
			}

			res[idx] = ok
			return nil
		})
	}

	if err := eg.Wait(); err != nil {
		return false, err
	}

	return allMatches(res), nil
}

func (h *ExpressionHandler) MatchOutputExpressions(ctx context.Context, output []byte) (bool, error) {
	if !h.HasOutputFilters() {
		return false, nil
	}
	// no output to match against, don't waste effort
	if string(output) == "" {
		return false, nil
	}

	eg, ctx := errgroup.WithContext(ctx)
	res := make([]bool, len(h.OutputExprList))

	var result any
	if err := json.Unmarshal(output, &result); err != nil {
		return false, fmt.Errorf("error deserializing output: %w", err)
	}

	var data map[string]any
	switch v := result.(type) {
	case map[string]any:
		data = map[string]any{"output": v}
	case []any:
		data = map[string]any{"output": v}
	case int64, float64, bool, string:
		data = map[string]any{"output": v}
	}

	for i, e := range h.OutputExprList {
		idx := i
		exp := e

		eg.Go(func() error {
			eval, err := expressions.NewBooleanEvaluator(ctx, exp)
			if err != nil {
				return fmt.Errorf("error initializing expression evaluator for output: %w", err)
			}

			ok, err := eval.Evaluate(ctx, expressions.NewData(data))
			if err != nil {
				// if there's an error, it likely means the data being matched is not of the same structure
				// map[string]any vs int64
				res[idx] = false
				return nil
			}

			res[idx] = ok
			return nil
		})
	}

	if err := eg.Wait(); err != nil {
		return false, err
	}

	return allMatches(res), nil
}

func allMatches(res []bool) bool {
	for _, v := range res {
		if !v {
			return false
		}
	}
	return true
}

// toSQLEventFilter parses the passed in nodes and converts them into SQL filter expressions
func (h *ExpressionHandler) toSQLFilters(ctx context.Context, nodes []*expr.Node) ([]sq.Expression, error) {
	filters := []sq.Expression{}

	for _, n := range nodes {
		res, err := h.SQLConverter(ctx, n)
		if err != nil {
			return nil, err
		}
		filters = append(filters, res...)

		// check for further nesting
		if n.Ands != nil {
			nested, err := h.toSQLFilters(ctx, n.Ands)
			if err != nil {
				return nil, err
			}

			switch len(nested) {
			case 0: // no op
			case 1:
				filters = append(filters, nested[0])
			default:
				filters = append(filters, sq.And(nested...))
			}
		}

		if n.Ors != nil {
			nested, err := h.toSQLFilters(ctx, n.Ors)
			if err != nil {
				return nil, err
			}

			switch len(nested) {
			case 0: // no op
			case 1:
				filters = append(filters, nested[0])
			default:
				filters = append(filters, sq.Or(nested...))
			}
		}
	}

	return filters, nil
}

// create filters for database queries in sqlite
// - ULID
// - event id (idempotency key)
// - event name
// - version
// - timestamp
//
// This applies to searching the events table, either by itself or when it is joined to runs for runs CEL search
func SQLiteConverter(ctx context.Context, n *expr.Node) ([]sq.Expression, error) {
	filters := []sq.Expression{}
	if n.HasPredicate() {
		literal := n.Predicate.Literal

		switch n.Predicate.Ident {
		case "event.id":
			id, ok := literal.(string)
			if !ok {
				return nil, fmt.Errorf("expects 'event.id' to be a string: %v", literal)
			}
			switch n.Predicate.Operator {
			case operators.Equals:
				filters = append(filters, sq.C("event_id").Eq(id))
			case operators.NotEquals:
				filters = append(filters, sq.C("event_id").Neq(id))
			}
		case "event.name":
			name, ok := literal.(string)
			if !ok {
				return nil, fmt.Errorf("expects 'event.name' to be a string: %v", literal)
			}
			switch n.Predicate.Operator {
			case operators.Equals:
				filters = append(filters, sq.C("event_name").Eq(name))
			case operators.NotEquals:
				filters = append(filters, sq.C("event_name").Neq(name))
			}
		case "event.ts":
			ts, ok := literal.(int64)
			if !ok {
				return nil, fmt.Errorf("expects 'event.ts' to be an integer: %v", literal)
			}
			var f sq.Expression
			field := "event_ts"

			switch n.Predicate.Operator {
			case operators.Greater:
				f = sq.C(field).Gt(ts)
			case operators.GreaterEquals:
				f = sq.C(field).Gte(ts)
			case operators.Equals:
				f = sq.C(field).Eq(ts)
			case operators.Less:
				f = sq.C(field).Lt(ts)
			case operators.LessEquals:
				f = sq.C(field).Lte(ts)
			case operators.NotEquals:
				f = sq.C(field).Neq(ts)
			}
			if f != nil {
				filters = append(filters, f)
			}
		case "event.v":
			v, ok := literal.(string)
			if !ok {
				return nil, fmt.Errorf("expects 'event.v' to be a string: %v", literal)
			}
			switch n.Predicate.Operator {
			case operators.Equals:
				filters = append(filters, sq.C("event_v").Eq(v))
			case operators.NotEquals:
				filters = append(filters, sq.C("event_v").Neq(v))
			}
		}
	}

	return filters, nil
}

// PostgresConverter creates filters for database queries in PostgreSQL (events table, no table qualification)
func PostgresConverter(ctx context.Context, n *expr.Node) ([]sq.Expression, error) {
	filters := []sq.Expression{}
	if n.HasPredicate() {
		literal := n.Predicate.Literal

		switch n.Predicate.Ident {
		case "event.id":
			id, ok := literal.(string)
			if !ok {
				return nil, fmt.Errorf("expects 'event.id' to be a string: %v", literal)
			}
			switch n.Predicate.Operator {
			case operators.Equals:
				filters = append(filters, sq.C("event_id").Eq(id))
			case operators.NotEquals:
				filters = append(filters, sq.C("event_id").Neq(id))
			}
		case "event.name":
			name, ok := literal.(string)
			if !ok {
				return nil, fmt.Errorf("expects 'event.name' to be a string: %v", literal)
			}
			switch n.Predicate.Operator {
			case operators.Equals:
				filters = append(filters, sq.C("event_name").Eq(name))
			case operators.NotEquals:
				filters = append(filters, sq.C("event_name").Neq(name))
			}
		case "event.ts":
			ts, ok := literal.(int64)
			if !ok {
				return nil, fmt.Errorf("expects 'event.ts' to be an integer: %v", literal)
			}
			var f sq.Expression
			field := "event_ts"

			switch n.Predicate.Operator {
			case operators.Greater:
				f = sq.C(field).Gt(ts)
			case operators.GreaterEquals:
				f = sq.C(field).Gte(ts)
			case operators.Equals:
				f = sq.C(field).Eq(ts)
			case operators.Less:
				f = sq.C(field).Lt(ts)
			case operators.LessEquals:
				f = sq.C(field).Lte(ts)
			case operators.NotEquals:
				f = sq.C(field).Neq(ts)
			}
			if f != nil {
				filters = append(filters, f)
			}
		case "event.v":
			v, ok := literal.(string)
			if !ok {
				return nil, fmt.Errorf("expects 'event.v' to be a string: %v", literal)
			}
			switch n.Predicate.Operator {
			case operators.Equals:
				filters = append(filters, sq.C("event_v").Eq(v))
			case operators.NotEquals:
				filters = append(filters, sq.C("event_v").Neq(v))
			}
		default:
			// Handle event.data.* (JSON extraction from events table using PostgreSQL syntax)
			if strings.HasPrefix(n.Predicate.Ident, "event.data.") {
				fieldPath := strings.TrimPrefix(n.Predicate.Ident, "event.data.")
				return handlePostgresJSONFilter("(event_data::jsonb)", fieldPath, literal, n.Predicate.Operator)
			}
		}
	}

	return filters, nil
}

// SpanEventSQLiteConverter converts CEL to SQL for runs CEL searches
func SpanEventSQLiteConverter(ctx context.Context, n *expr.Node) ([]sq.Expression, error) {
	filters := []sq.Expression{}
	if !n.HasPredicate() {
		return filters, nil
	}

	literal := n.Predicate.Literal
	ident := n.Predicate.Ident
	op := n.Predicate.Operator

	// TODO: dev server actually only goes through run/cel.go, but event_cel get used by monorepo
	// TODO: possibly move all event expression handling to event_cel/cel.go so it does get used by dev server

	// Handle event.data.* (JSON extraction from events table)
	if strings.HasPrefix(ident, "event.data.") {
		fieldPath := strings.TrimPrefix(ident, "event.data.")
		jsonPath := fmt.Sprintf("$.%s", fieldPath)
		return handleSQLiteJSONFilter("events.event_data", jsonPath, literal, op)
	}

	// Handle searches on output.*
	// Output can be either {"data": ...} for success or {"error": ...} for errors.
	// We search both paths so output.message matches either case.
	if strings.HasPrefix(ident, "output.") {
		fieldPath := strings.TrimPrefix(ident, "output.")
		return handleSQLiteOutputFilter(fieldPath, literal, op)
		// Alternative: only search $.data.fieldPath (doesn't match errors)
		// jsonPath := fmt.Sprintf("$.data.%s", fieldPath)
		// return handleSQLiteJSONFilter("spans.output", jsonPath, literal, op)
	}

	// TODO: are we guaranteed n has event at this point or could it be something else
	// TODO: rename handle to build

	// Reuse SQLiteConverter for other event.* fields
	return SQLiteConverter(ctx, n)
}

func handleSQLiteJSONFilter(column, jsonPath string, literal interface{}, op string) ([]sq.Expression, error) {
	// Use NULLIF to convert empty strings to NULL. json_extract(NULL, path) safely returns NULL.
	// This handles the case where Go's string(nil) produces '' which is invalid JSON.
	jsonExpr := fmt.Sprintf("json_extract(NULLIF(%s, ''), '%s')", column, jsonPath)

	var filters []sq.Expression
	var err error

	switch v := literal.(type) {
	case string:
		filters, err = handleStringOp(jsonExpr, v, op)
	case int64:
		numExpr := fmt.Sprintf("CAST(%s AS NUMERIC)", jsonExpr)
		filters, err = handleNumericOp(numExpr, v, op)
	case float64:
		numExpr := fmt.Sprintf("CAST(%s AS NUMERIC)", jsonExpr)
		filters, err = handleNumericOp(numExpr, v, op)
	default:
		return nil, fmt.Errorf("unsupported literal type: %T", literal)
	}

	if err != nil {
		return nil, err
	}

	return filters, nil
}

// handleSQLiteOutputFilter searches both $.data.fieldPath and $.error.fieldPath
// since output can be {"data": ...} for success or {"error": ...} for errors.
func handleSQLiteOutputFilter(fieldPath string, literal interface{}, op string) ([]sq.Expression, error) {
	column := "spans.output"
	dataPath := fmt.Sprintf("$.data.%s", fieldPath)
	errorPath := fmt.Sprintf("$.error.%s", fieldPath)

	dataFilters, err := handleSQLiteJSONFilter(column, dataPath, literal, op)
	if err != nil {
		return nil, err
	}
	errorFilters, err := handleSQLiteJSONFilter(column, errorPath, literal, op)
	if err != nil {
		return nil, err
	}

	// Match if either $.data.field or $.error.field matches
	dataFilter := sq.And(dataFilters...)
	errorFilter := sq.And(errorFilters...)
	return []sq.Expression{sq.Or(dataFilter, errorFilter)}, nil
}

func handleStringOp(expr string, value string, op string) ([]sq.Expression, error) {
	switch op {
	case operators.Equals:
		return []sq.Expression{sq.L(expr).Eq(value)}, nil
	case operators.NotEquals:
		return []sq.Expression{sq.L(expr).Neq(value)}, nil
	}
	return nil, fmt.Errorf("unsupported string operator: %s", op)
}

func handleNumericOp(expr string, value interface{}, op string) ([]sq.Expression, error) {
	switch op {
	case operators.Equals:
		return []sq.Expression{sq.L(expr).Eq(value)}, nil
	case operators.NotEquals:
		return []sq.Expression{sq.L(expr).Neq(value)}, nil
	case operators.Greater:
		return []sq.Expression{sq.L(expr).Gt(value)}, nil
	case operators.GreaterEquals:
		return []sq.Expression{sq.L(expr).Gte(value)}, nil
	case operators.Less:
		return []sq.Expression{sq.L(expr).Lt(value)}, nil
	case operators.LessEquals:
		return []sq.Expression{sq.L(expr).Lte(value)}, nil
	}
	return nil, fmt.Errorf("unsupported numeric operator: %s", op)
}

// SpanEventPostgresConverter converts CEL to SQL for runs CEL searches (PostgreSQL)
func SpanEventPostgresConverter(ctx context.Context, n *expr.Node) ([]sq.Expression, error) {
	filters := []sq.Expression{}
	if !n.HasPredicate() {
		return filters, nil
	}

	literal := n.Predicate.Literal
	ident := n.Predicate.Ident
	op := n.Predicate.Operator

	// Handle event.data.* (VARCHAR column needs cast to JSONB)
	if strings.HasPrefix(ident, "event.data.") {
		fieldPath := strings.TrimPrefix(ident, "event.data.")
		// event_data is VARCHAR, so we need to cast to jsonb first
		// Use NULLIF to handle empty strings which would fail the cast
		return handlePostgresJSONFilter("(NULLIF(events.event_data, '')::jsonb)", fieldPath, literal, op)
	}

	// Handle output.* (JSONB extraction from spans table)
	// Output is stored as double-encoded JSON (a JSON string containing {"data": ...} or {"error": ...})
	if strings.HasPrefix(ident, "output.") {
		fieldPath := strings.TrimPrefix(ident, "output.")
		return handlePostgresOutputFilter(fieldPath, literal, op)
	}

	// Reuse PostgresConverter for other event.* fields
	return PostgresConverter(ctx, n)
}

// handlePostgresOutputFilter searches both 'data' and 'error' paths for output.* CEL expressions
// since output can be {"data": ...} for success or {"error": ...} for errors.
func handlePostgresOutputFilter(fieldPath string, literal interface{}, op string) ([]sq.Expression, error) {
	// Output is stored as double-encoded JSON (a JSON string)
	// We parse twice: first to get the string, then to get the actual object
	dataColumn := "(((spans.output::jsonb)#>>'{}')::jsonb->'data')"
	errorColumn := "(((spans.output::jsonb)#>>'{}')::jsonb->'error')"

	dataFilters, err := handlePostgresJSONFilter(dataColumn, fieldPath, literal, op)
	if err != nil {
		return nil, err
	}
	errorFilters, err := handlePostgresJSONFilter(errorColumn, fieldPath, literal, op)
	if err != nil {
		return nil, err
	}

	// Match if either data.field or error.field matches
	dataFilter := sq.And(dataFilters...)
	errorFilter := sq.And(errorFilters...)
	return []sq.Expression{sq.Or(dataFilter, errorFilter)}, nil
}

func handlePostgresJSONFilter(column, fieldPath string, literal interface{}, op string) ([]sq.Expression, error) {
	// Add NOT NULL check to prevent JSONB extraction from failing
	notNullCheck := sq.L(fmt.Sprintf("%s IS NOT NULL", column))
	// Postgres: use #>> for path traversal to handle nested fields (e.g., "foo.bar" -> '{foo,bar}')
	// Convert dot-notation path to PostgreSQL array path format
	pathParts := strings.Split(fieldPath, ".")
	pgPath := fmt.Sprintf("{%s}", strings.Join(pathParts, ","))
	jsonExpr := fmt.Sprintf("%s#>>'%s'", column, pgPath)

	var filters []sq.Expression
	var err error

	switch v := literal.(type) {
	case string:
		filters, err = handleStringOp(jsonExpr, v, op)
	case int64:
		numExpr := fmt.Sprintf("(%s)::numeric", jsonExpr)
		filters, err = handleNumericOp(numExpr, v, op)
	case float64:
		numExpr := fmt.Sprintf("(%s)::numeric", jsonExpr)
		filters, err = handleNumericOp(numExpr, v, op)
	case bool:
		// PostgreSQL JSONB stores booleans as 'true'/'false' strings when extracted with #>>
		boolStr := "false"
		if v {
			boolStr = "true"
		}
		filters, err = handleStringOp(jsonExpr, boolStr, op)
	default:
		return nil, fmt.Errorf("unsupported literal type: %T", literal)
	}

	if err != nil {
		return nil, err
	}

	// Prepend the NOT NULL check
	return append([]sq.Expression{notNullCheck}, filters...), nil
}
