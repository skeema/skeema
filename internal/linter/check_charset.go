package linter

import (
	"fmt"
	"regexp"
	"strings"

	"github.com/skeema/skeema/internal/tengo"
)

func init() {
	rule := Rule{
		CheckerFunc:     TableChecker(charsetChecker),
		Name:            "charset",
		Description:     "Only allow character sets listed in --allow-charset",
		DefaultSeverity: SeverityWarning,
	}
	rule.RelatedListOption(
		"allow-charset",
		"latin1,utf8mb4",
		"List of allowed character sets for --lint-charset",
		true, // must specify at least 1 allowed charset if --lint-charset is "warning" or "error"
	)
	RegisterRule(rule)
}

func charsetChecker(table *tengo.Table, createStatement string, _ *tengo.Schema, opts *Options) []Note {
	// In ancient flavors where I_S and/or SHOW CREATE still used "utf8" for the
	// the legacy 3-byte utf8mb3 character set, automatically add "utf8" to the
	// allow-list if "utf8mb3" is on it. Skeema v1 did this in *both* directions
	// for *all* flavors; however that is no longer viable now that MariaDB 13.1
	// remaps utf8 to utf8mb4. So the new Skeema v2 approach is for users to only
	// ever specify it in Skeema config as "utf8mb3", and this logic correctly
	// remaps it for very old flavors that still internally call it "utf8" in
	// metadata.
	if opts.IsAllowed("charset", "utf8mb3") && !opts.flavor.MinMySQL(8, 0, 30) && !opts.flavor.MinMariaDB(10, 6) && !opts.IsAllowed("charset", "utf8") {
		allowList := opts.AllowList("charset")
		allowList = append(allowList, "utf8")
		opts.RuleConfig["charset"] = allowList
	}

	// Check the table's default charset. If it fails, return a single
	// Note without checking individual columns, as we don't want a bunch
	// of redundant messages for columns using the table default charset.
	if !opts.IsAllowed("charset", table.CharSet) {
		re := regexp.MustCompile(fmt.Sprintf(`(?i)(default)?\s*(character\s+set|charset|collate)\s*=?\s*(%s|%s)`, table.CharSet, table.Collation))
		note := Note{
			LineOffset: FindLastLineOffset(re, createStatement),
			Summary:    "Character set not permitted",
			Message:    makeCharsetMessage(table, nil, opts),
		}
		return []Note{note}
	}

	// Now check individual columns
	var results []Note
	for _, col := range table.Columns {
		if col.CharSet != "" && !opts.IsAllowed("charset", col.CharSet) {
			results = append(results, Note{
				LineOffset: FindColumnLineOffset(col, createStatement),
				Summary:    "Character set not permitted",
				Message:    makeCharsetMessage(table, col, opts),
			})
		}
	}
	return results
}

func makeCharsetMessage(table *tengo.Table, column *tengo.Column, opts *Options) string {
	var subject, charSet, using, allowedList, moreInfo string
	if column == nil {
		subject = table.ObjectKey().String()
		charSet = table.CharSet
		using = "default character set"
	} else {
		subject = fmt.Sprintf("Column %s of %s", column.Name, table.ObjectKey())
		charSet = column.CharSet
		using = "character set"
	}
	allowedCharSets := opts.AllowList("charset")
	if len(allowedCharSets) == 1 {
		allowedList = fmt.Sprintf(" Only the %s character set is listed in option allow-charset.", allowedCharSets[0])
	} else {
		allowedList = fmt.Sprintf(" The following character sets are listed in option allow-charset: %s.", strings.Join(allowedCharSets, ", "))
	}
	if (charSet == "utf8" || charSet == "utf8mb3") && opts.IsAllowed("charset", "utf8mb4") {
		moreInfo = fmt.Sprintf("\nTo permit storage of all valid four-byte UTF-8 characters, use the utf8mb4 character set instead of the legacy three-byte %s character set.", charSet)
	} else if charSet == "binary" {
		moreInfo = "\nUsing equivalent binary column types (e.g. BINARY, VARBINARY, BLOB) is preferred for readability."
	}
	return fmt.Sprintf("%s is using %s %s, which is not configured to be permitted.%s%s", subject, using, charSet, allowedList, moreInfo)
}
