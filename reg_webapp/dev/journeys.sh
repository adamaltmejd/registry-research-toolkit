# shellcheck shell=bash
# shellcheck disable=SC2034,SC2154 # dev.sh defines and reads ab_session, dev_url, out_dir
# The SPA's user journeys, sourced by `dev.sh flows` (which defines `ab`, `settled`,
# `dev_url` and `out_dir`). Each journey drives the real servers in a fresh
# agent-browser session (fresh storage), clicks with the pointer, and asserts only
# what the rendered page shows (text, roles and names, the URL) plus, in J5, the saved
# project file. A click a journey cannot make is a suspected UI defect, never routed
# around with keyboard input. Keys only enter text: `fill` types into a field, and the
# search field's results open as it is typed in, as a user sees. Layout, focus and the other widths are the rendered
# design review's. Names and values are the fixtures': webapp-dev
# (conformance/cases/fixtures/webapp-dev) and the paired holdings fixture
# (conformance/cases/holdings). Each journey's comment names the regression it catches.

# Fail the journey with a message.
fail() {
	echo "journey: FAIL $journey — $*" >&2
	return 1
}

# Pointer click on the element with this role and exact accessible name, once it is
# there.
press() {
	see "$1" "$2" || return 1
	ab find role "$1" click --name "$2" --exact >/dev/null || fail "could not click $1 \"$2\""
}
# Pointer click on the browse tree's row with this name. An open branch's treeitem holds
# its children too, so its middle is one of them: click the label that names it.
press_row() {
	see treeitem "$1" || return 1
	local id
	id=$(ab eval "[...document.querySelectorAll('[role=treeitem]')]
		.map((item) => document.getElementById(item.getAttribute('aria-labelledby')))
		.find((label) => label.textContent.trim() === '$1').id") || fail "no label for treeitem \"$1\"" || return 1
	ab click "[id=$id]" >/dev/null || fail "could not click treeitem \"$1\""
}
# The element with this role and exact name is on the page, within 10 s.
see() {
	local tries=50
	until ab find role "$1" text --name "$2" --exact >/dev/null 2>&1; do
		tries=$((tries - 1))
		if [ "$tries" -eq 0 ]; then
			ab find role "$1" text --name "$2" --exact >/dev/null # its "Names seen"
			fail "no $1 \"$2\" appeared"
			return 1
		fi
		sleep 0.2
	done
}
# Type into the field with this role and name: the pointer cannot enter text.
fill() {
	see "$1" "$2" || return 1
	ab find role "$1" fill "$3" --name "$2" --exact >/dev/null || fail "could not fill $1 \"$2\""
}
# Wait for text to render, or for the URL to match a glob; then for the data to land.
wait_text() { ab wait --text "$1" >/dev/null || fail "\"$1\" never rendered"; }
wait_url() {
	ab wait --url "$1" >/dev/null || fail "never reached $1 (at $(ab get url))" || return 1
	settled
}
# The accessibility tree does, or does not, match an extended regex. The snapshot is
# taken first: a failed snapshot fails the check, never reads as "absent".
snapshot() { ab snapshot -c || fail "could not read the page's accessibility tree"; }
tree() {
	local page
	page=$(snapshot) || return 1
	grep -qE -- "$1" <<<"$page" || fail "the page has no /$1/"
}
no_tree() {
	local page
	page=$(snapshot) || return 1
	if grep -qE -- "$1" <<<"$page"; then fail "the page still has /$1/"; fi
}
visit() { ab open "$dev_url$1" >/dev/null && settled; }
# Open a project file through the Project page's file input (the native chooser the
# "Open project_data.json…" button raises cannot be clicked).
open_project() {
	visit /project || return 1
	ab upload 'input[type=file]' "$1" >/dev/null || fail "could not open $1"
}
shot() { ab screenshot --full "$out_dir/$journey.png" >/dev/null || fail "could not save the screenshot"; }
# /project says the project is ready: its check ended with "What will be delivered"
# (shown for ready or warnings) and no verdict row (a ready project shows none, #2417).
ready() {
	see heading "What will be delivered" &&
		no_tree "Has warnings|Has problems|Check did not run|Checking"
}
# /project says the check ended with warnings only: "Has warnings" and no problem.
warned() {
	see heading "What will be delivered" && tree "Has warnings" &&
		no_tree "Has problems|Check did not run|Checking"
}

WEBAPP_PROJECT=$root/conformance/cases/fixtures/webapp-dev/project_data.json

# J1 browse page types. Fails if a provider, register or variable route stops
# dispatching to its page, the trail stops naming the ancestors, a table row's pill
# stops narrowing the register's variables and the browse column's (#2110), or a table
# address stops opening its register's page with that table's filter on (#2316). The
# fixture's Familjer table holds one of Hushållsregistret's five variables (Antal), so
# the filter must leave "1 of 5 variables shown" and the column must lose "Bransch": a
# filter that narrows nothing leaves 5 of 5. Also fails if `/catalog` stops becoming
# `/` (maintainer 2026-11-11, #2403).
j_browse() {
	visit /catalog && [ "$(ab get url)" = "$dev_url/" ] ||
		fail "/catalog did not become / (maintainer 2026-11-11, #2403)" || return 1
	press_row "Demoleverantören" && wait_url "**/catalog/demo" &&
		see listbox "Variables in Demoleverantören" &&
		press_row "Hushållsregistret" && wait_url "**/catalog/demo/hush" &&
		see heading "Hushållsregistret" &&
		tree 'checkbox "Familjer" \[checked=false' &&
		press checkbox "Familjer" && wait_text "1 of 5 variables shown" &&
		tree 'checkbox "Familjer" \[checked=true' || return 1
	if ab find role option text --name "Bransch" --exact >/dev/null 2>&1; then
		fail "the browse column kept a variable the table filter leaves out (#2110)"
		return 1
	fi
	visit /catalog/demo/hush/fam && see heading "Hushållsregistret" &&
		tree 'checkbox "Familjer" \[checked=true' && wait_text "1 of 5 variables shown" &&
		see link "Demoleverantören" &&
		press link "Antal personer" && wait_url "**/catalog/demo/hush/antal" &&
		see heading "Antal personer" && shot
}

# J2 search. Fails if the top-bar field stops showing its results as text is typed
# (#2398), a register opened from them lists fewer than all its variables (the text
# stayed behind as a filter: Andra registret's "Kod" rows do not match "andra"), the
# palette stops finding a variable by name and opening its page, the variables
# column's filter box stops narrowing its column (9 rows in Basregistret, 3 match
# "in"), or the box keeps its text when another register opens.
j_search() {
	visit / && fill combobox "Search registers, variables" andra &&
		press option "Andra registret" && wait_url "**/catalog/demo2/reg" &&
		see option "Kod, 2019" &&
		no_tree 'combobox "Search registers, variables".*: ' &&
		fill combobox "Search registers, variables" kön &&
		press option "Kön Basregistret" &&
		wait_url "**/catalog/demo/bas/kon" && see heading "Kön" &&
		fill searchbox "Filter variables" in && wait_text "3 of 9" &&
		see option "Inkomstmått" && no_tree 'option "Kön"' &&
		press_row "Hushållsregistret" && wait_url "**/catalog/demo/hush" &&
		see option "Antal personer" &&
		no_tree 'searchbox "Filter variables".*: ' && shot
}

# J3 open a variable. Fails if the variable page loses its lane per table or the
# catalog type in plain words (Antal's int: Whole number), or a value set of 20 codes or
# fewer stops opening at once with its codes and no search field (#2320).
j_variable() {
	visit /catalog/demo/hush/antal && see heading "Antal personer" &&
		see list "Variable columns" &&
		tree 'image "Antal, Antal personer, Familjer, 2021–2022' &&
		tree 'image "Antal, Antal personer, Individer, 2021' &&
		wait_text "Whole number" &&
		visit /catalog/demo/bas/kon && wait_text "Kvinna" && tree 'StaticText "Man"' &&
		no_tree 'searchbox "Search codes"' && shot
}

# J4 classification version, picked with the mouse (maintainer 2026-11-05). Fails if
# the default (latest started) version is not picked, or a pointer press on an older
# span does not switch the page to that version's codes. Versions: webapp-dev
# curation/classifications.toml.
j_classification() {
	visit /catalog/class/demo-utb && see heading "Utbildningsnomenklatur" &&
		tree 'radio "Utbildningsnivå 2020" \[checked=true' &&
		see heading "Codes in Utbildningsnivå 2020" &&
		press radio "Utbildningsnivå 2000, 2000–2019" &&
		wait_text "Codes in Utbildningsnivå 2000" &&
		tree 'radio "Utbildningsnivå 2000, 2000–2019" \[checked=true' &&
		tree 'radio "Utbildningsnivå 2020" \[checked=false' && shot
}

# J5 build an order and save it. Fails if opening a project_data.json stops reaching the
# catalog check, a variable ticked on its page is not added to the project, the
# draft does not survive a reload, or the saved project_data.json loses the project or
# the added column (the file's contract is reg-core's validator's). The project also
# holds data entered by hand (a column beside the catalog ones and a source of its
# own): the page must show both as such, and an edit elsewhere must not drop them. The
# column beside the catalog ones is extracted unchecked, so the check ends with its
# `manual_item` warning and no problem (crates/DESIGN.md, "Manual columns").
j_order() {
	local saved=$out_dir/order-project_data.json
	local project=$out_dir/order-project.json
	bun -e 'const p = await Bun.file(process.argv[1]).json();
		p.sources[0].bindings.push({ manual: { column: "Termin", type: "text", codes: [{ code: "HT" }, { code: "VT" }] } });
		p.sources.push({ name: "nya", manual: { provider: "UHR", register: "NyA antagning" }, period: [2006, { from: 2008, to: 2009 }],
			bindings: [{ manual: { column: "LopNr", type: "identifier" } }, { manual: { column: "Urval", type: "text" } }] });
		await Bun.write(process.argv[2], JSON.stringify(p))' \
		"$WEBAPP_PROJECT" "$project" || return 1
	open_project "$project" && warned &&
		see heading "UHR: NyA antagning" && see button "Remove Termin from Basregistret" &&
		wait_text "Not in the catalog, entered by hand" &&
		visit /catalog/demo/hush/antal &&
		press checkbox "Antal, Antal personer, Familjer, 2021–2022, check to add" &&
		press button "Add 1 variable to project" &&
		tree 'checkbox "Antal, Antal personer, Familjer, 2021–2022, in project, check to remove"' &&
		visit /project && ab reload >/dev/null && settled &&
		see heading "Hushållsregistret" && see link "Antal personer" &&
		warned || return 1
	local ref
	ref=$(ab snapshot -i | sed -n 's/.*button "Download project_data.json" \[ref=\(e[0-9]*\)\].*/\1/p')
	[ -n "$ref" ] || fail "no Download project_data.json button" || return 1
	ab download "@$ref" "$saved" >/dev/null || fail "the download did not save" || return 1
	bun -e 'const p = await Bun.file(process.argv[1]).json();
		const bound = p.sources.flatMap((s) => s.bindings.map((b) => b.variable));
		const kept = JSON.stringify(p.sources[0].bindings.at(-1)) === JSON.stringify({ manual: { column: "Termin", type: "text", codes: [{ code: "HT" }, { code: "VT" }] } })
			&& p.sources.some((s) => s.name === "nya" && s.manual.register === "NyA antagning" && s.bindings.length === 2);
		process.exit(p.name === "Baseline study" && bound.includes("demo/hush/antal") && kept ? 0 : 1)' \
		"$saved" || fail "the saved project lost its name, demo/hush/antal or the data entered by hand" || return 1
	shot
}

# J6 phone (375 px): the phone path of browse and search (#2403). Fails if the search
# field is not there on load (folded behind a button), a search result does not open
# its page, the menu button stops showing the register browser or stops reporting it
# open, choosing a register or a provider does not open its page with the browser
# closed, the variables column is drawn, or the register page's filter box stops
# narrowing its list (Hushållsregistret's five variables; "bransch" matches "Bransch"
# only).
j_narrow() {
	visit /catalog/demo/bas && see heading "Basregistret" &&
		fill combobox "Search registers, variables" andra &&
		press option "Andra registret" && wait_url "**/catalog/demo2/reg" &&
		see heading "Andra registret" &&
		tree 'button "Browse registers" \[expanded=false' &&
		press button "Browse registers" &&
		tree 'button "Browse registers" \[expanded=true' &&
		press_row "Hushållsregistret" && wait_url "**/catalog/demo/hush" &&
		see heading "Hushållsregistret" && no_tree 'treeitem "Basregistret"' &&
		no_tree 'listbox "Variables' &&
		fill searchbox "Filter this register's variables" bransch && wait_text "1 of 5" &&
		see link "Bransch" && no_tree 'link "Namn"' &&
		press button "Browse registers" && press_row "Demoleverantören" &&
		wait_url "**/catalog/demo" && see heading "Demoleverantören" &&
		no_tree 'treeitem "Hushållsregistret"' && shot
}

# J7 steward-held view (paired fixture). Fails if the pairing is ignored (steward
# branding), held-only search drops a supplemental provider's variables, a held
# variable loses its table and years (spans name no file, #2321), or the check
# stops refusing a column the steward does not hold (RelativeId: in the catalog, not in Pool) or stops naming
# the received row key once it is removed, or names the column it refuses by a
# placeholder instead of its catalog name (#2220). Project: holdings order-key-requirements.json.
j_steward() {
	local project=$out_dir/steward-project.json
	bun -e 'const f = await Bun.file(process.argv[1]).json();
		f.project.sources[0].bindings.push({ variable: "demo/held/relative-id" });
		await Bun.write(process.argv[2], JSON.stringify(f.project))' \
		"$root/conformance/cases/holdings/order-key-requirements.json" "$project" || return 1
	visit /catalog/demo/held && [ "$(ab get title)" = "Synthetic steward" ] ||
		fail "the page title is not the steward's" || return 1
	fill combobox "Search registers, variables" position &&
		see option "Second position Delivery slots" &&
		fill searchbox "Filter variables" Late && wait_text "Late measure" &&
		press option "Late measure" && wait_url "**/catalog/demo/held/late" &&
		tree 'image "Late, Late measure, Held reference metadata, 2019–2020' &&
		open_project "$project" && wait_text "Has problems: 1 problem." &&
		press button "Remove Relative identifier, ordinary orderable column from Held reference metadata" &&
		press button "Remove column" && wait_text "Received_Id" && shot
}

# name:fixture:viewport. A run serves one fixture and runs that fixture's journeys.
JOURNEYS=(
	browse:webapp-dev:1280x900
	search:webapp-dev:1280x900
	variable:webapp-dev:1280x900
	classification:webapp-dev:1280x900
	order:webapp-dev:1280x900
	narrow:webapp-dev:375x812
	steward:paired:1280x900
)

# The page's uncaught exceptions, one first line each. Fails closed: a failed command
# or a response that is not a successful error list is an error, never "none".
page_errors() {
	local json
	json=$(ab errors --json) || return 1
	printf '%s' "$json" | bun -e 'const r = await Bun.stdin.json();
		if (r.success !== true || !Array.isArray(r.data?.errors)) process.exit(1);
		for (const e of r.data.errors) console.log(e.text.split("\n")[0])'
}

# Run the named journeys (none: every journey of the served fixture), each in its own
# session, then check the page threw nothing. Prints each journey's time.
run_journeys() {
	local entry name fixture viewport started rc=0 ran=0 errors
	for name in "$@"; do
		[[ " ${JOURNEYS[*]} " == *" $name:"* ]] || {
			echo "journey: unknown \"$name\"; pick from ${JOURNEYS[*]%%:*}" >&2
			return 2
		}
	done
	for entry in "${JOURNEYS[@]}"; do
		IFS=: read -r name fixture viewport <<<"$entry"
		if [ "$#" -gt 0 ]; then
			[[ " $* " == *" $name "* ]] || continue
		else
			[ "$fixture" = "${REG_WEBAPP_FIXTURE:-webapp-dev}" ] || continue
		fi
		journey=$name
		ab_session="reg-webapp-$$-$name"
		started=$SECONDS
		if ab set viewport "${viewport%x*}" "${viewport#*x}" >/dev/null && "j_$name"; then
			if ! errors=$(page_errors); then
				fail "could not read the page's errors" || rc=1
			elif [ -n "$errors" ]; then
				fail "the page threw: $errors" || rc=1
			else
				echo "journey: OK $name ($((SECONDS - started)) s)"
			fi
		else
			rc=1
		fi
		ab close >/dev/null 2>&1
		ran=$((ran + 1))
	done
	ab_session=""
	[ "$ran" -gt 0 ] || {
		echo "journey: none selected from ${JOURNEYS[*]}" >&2
		return 2
	}
	return "$rc"
}
