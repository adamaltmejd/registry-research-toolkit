import type { JSX } from "@solidjs/web";
import {
  Popover,
  PopoverContent,
  PopoverTitle,
  PopoverTrigger,
} from "@ui-sdk/solid/popover";
import { Tabs, TabsList, TabsPanel, TabsTab } from "@ui-sdk/solid/tabs";
import { For, Match, Switch } from "solid-js";
import { catalogHref } from "./catalog";
import {
  CLASSIFICATIONS,
  CLASSIFICATIONS_LABEL,
  catalogRootChildren,
} from "./catalog_names";
import styles from "./Landing.module.css";
import { createCatalogRead } from "./reactive";
import { rise } from "./ui/rise";
import { Skeleton } from "./ui/Skeleton";
import { StatusRow } from "./ui/StatusRow";

/** regkit.se's start page (frontend/DESIGN.md → "Home"): the title, the data
 * holders, how the toolkit's three parts work together and the install
 * commands, on one centred grid. Static markup apart from the data holders. */
export function Landing() {
  return (
    <article class={styles.page}>
      <header class={styles.hero}>
        <h1 class={styles.title}>Register Research Toolkit</h1>
        <p class={styles.lead}>
          Tools for agent-assisted work on Swedish microdata.
        </p>
      </header>
      <DataHolders />
      <Parts />
      <Install />
    </article>
  );
}

/** The catalog's way in on the page: one link per data holder, in the
 * provider column's order, then the classifications. */
function DataHolders() {
  const root = createCatalogRead(catalogRootChildren);
  return (
    <section
      id="holders"
      class={styles.pane}
      aria-labelledby="holders-title"
      aria-busy={root().loading ? "true" : undefined}
    >
      <div class={styles.paneHead}>
        <h2 id="holders-title">Browse by data holder</h2>
        <p>Or search for a register or variable at the top of the page.</p>
      </div>
      <Switch
        fallback={
          <StatusRow tone="error">
            The data holders did not load. Reload the page to try again.
          </StatusRow>
        }
      >
        <Match when={root().loading}>
          <Skeleton count={4} />
        </Match>
        <Match when={root().value}>
          {(providers) => (
            <ul class={styles.holders}>
              <For each={providers()} keyed={(provider) => provider.fqid}>
                {(provider) => (
                  <li>
                    <a href={catalogHref(provider().fqid)}>
                      {provider().name ?? provider().fqid}
                    </a>
                    <span class={styles.count}>
                      {provider().registers.length === 1
                        ? "1 register"
                        : `${provider().registers.length} registers`}
                    </span>
                  </li>
                )}
              </For>
              <li>
                <a href={catalogHref(CLASSIFICATIONS)}>
                  {CLASSIFICATIONS_LABEL}
                </a>
              </li>
            </ul>
          )}
        </Match>
      </Switch>
    </section>
  );
}

/** The three parts are the diagram: three panes joined by labelled arrows,
 * in a row where they fit and a column on a phone. */
function Parts() {
  return (
    <section class={styles.how} aria-labelledby="how-title">
      <h2 id="how-title">How it works</h2>
      <div class={styles.parts}>
        <section class={[styles.pane, styles.part]}>
          <h3>Find data in the catalog</h3>
          <p>
            Registers, variables, value codes and years from SCB,
            Socialstyrelsen and other data holders, with their documentation. It
            holds no personal data.
          </p>
          <p>
            Agents read it over MCP, at <code>https://regkit.se/mcp</code>.
          </p>
          <p class={styles.more}>
            <a href="#holders">Browse the catalog</a>
          </p>
        </section>
        <div class={styles.edge}>
          <span>metadata</span>
          <span class={styles.arrow} aria-hidden="true" />
        </div>
        <section class={[styles.pane, styles.part]}>
          <h3>Write code on mock data</h3>
          <p>
            On your computer, the plugin sets up a project folder around your
            data order, <code>project_data.json</code>, and makes mock data with
            the same tables, columns and codes as the real delivery.
          </p>
          <p>
            Your agent writes and tests the analysis on the mock data. It never
            sees the real data.
          </p>
          <p class={styles.more}>
            <a href="#install">Install</a>
          </p>
        </section>
        <div class={[styles.edge, styles.both]}>
          <span>code</span>
          <span class={styles.arrow} aria-hidden="true" />
          <span class={[styles.arrow, styles.back]} aria-hidden="true" />
          <span>approved results</span>
        </div>
        <section class={[styles.pane, styles.part]}>
          <h3>Run it where the data is</h3>
          <p>
            A person runs the code on MONA. On a private research server, the
            toolkit's runner runs it.
          </p>
          <p>
            The <ExportGate /> checks the results. Only what a person then
            approves leaves the server.
          </p>
        </section>
      </div>
    </section>
  );
}

/** "export gate" in the third part's prose: a button that opens the gate's
 * rules in a popover, so the three panes stay short. */
function ExportGate() {
  return (
    <Popover>
      <PopoverTrigger class={styles.term}>export gate</PopoverTrigger>
      <PopoverContent
        initialFocus="content"
        sideOffset={8}
        // The edge gap the popover's CSS width leaves (spacing.4).
        collisionPadding={16}
        class={rise(styles.popover)}
      >
        <div class={styles.gate}>
          <PopoverTitle>What the export gate checks</PopoverTitle>
          <p>The gate checks the results and writes what can be exported:</p>
          <ul>
            <li>Only tables and columns declared beforehand pass.</li>
            <li>Nothing shaped like a personal identity number passes.</li>
            <li>
              By default, figures about fewer than 10 people are left out,
              counts get a little noise and statistics are rounded.
            </li>
          </ul>
          <p>If a check fails, nothing is exported.</p>
          <p>
            The gate follows the{" "}
            <a href="https://securedatagroup.org/sdc-handbook/">
              <cite>
                Handbook on Statistical Disclosure Control for Outputs
              </cite>
            </a>
            .
          </p>
        </div>
      </PopoverContent>
    </Popover>
  );
}

/** The agent plugin, one tab per agent, then the local tools (their details
 * are in plugins/regkit/README.md → "Local tools"). */
function Install() {
  return (
    <section id="install" class={styles.pane} aria-labelledby="install-title">
      <h2 id="install-title">Install</h2>
      <AgentPlugin />
      <Tools />
    </section>
  );
}

function AgentPlugin() {
  return (
    <section class={styles.subsection} aria-labelledby="plugin-title">
      <h3 id="plugin-title">Agent plugin</h3>
      <Tabs defaultValue="claude">
        <TabsList aria-label="Agent" class={styles.tabList}>
          <TabsTab value="claude" class={styles.tab}>
            Claude Code
          </TabsTab>
          <TabsTab value="codex" class={styles.tab}>
            Codex
          </TabsTab>
          <TabsTab value="other" class={styles.tab}>
            Other agents
          </TabsTab>
        </TabsList>
        <TabsPanel value="claude" class={styles.panel}>
          <p>In a terminal:</p>
          <Commands label="Claude Code install commands">
            <code>
              claude plugin marketplace add adamaltmejd/regkit --sparse
              .claude-plugin plugins/regkit
            </code>
            <code>claude plugin install regkit@regkit</code>
          </Commands>
        </TabsPanel>
        <TabsPanel value="codex" class={styles.panel}>
          <p>In a terminal:</p>
          <Commands label="Codex install commands">
            <code>
              codex plugin marketplace add adamaltmejd/regkit --sparse
              .agents/plugins --sparse plugins/regkit
            </code>
            <code>codex plugin add regkit@regkit</code>
          </Commands>
        </TabsPanel>
        <TabsPanel value="other" class={styles.panel}>
          <p>
            Add this URL as a remote MCP server for the catalog, without the
            plugin's skills.
          </p>
          <Commands label="MCP server URL">
            <code>https://regkit.se/mcp</code>
          </Commands>
        </TabsPanel>
      </Tabs>
    </section>
  );
}

function Tools() {
  return (
    <section class={styles.subsection} aria-labelledby="tools-title">
      <h3 id="tools-title">Tools</h3>
      <p>
        Command-line tools that make mock data and run projects on a private
        research server.
      </p>
      <Commands label="Homebrew install command">
        <code>brew install adamaltmejd/tap/regkit</code>
      </Commands>
      <p>
        On Linux without Homebrew, ask your agent to run the plugin's{" "}
        <code>scripts/install.sh</code>. On Windows, use WSL and install with
        Homebrew there.
      </p>
    </section>
  );
}

/** A block of commands, one `<code>` per line with no text between them:
 * a copy reads as the lines shown. A command never wraps (a break at a hyphen reads as two words): the block
 * scrolls, so it is a named, focusable region a keyboard can scroll (axe
 * scrollable-region-focusable). */
function Commands(props: { label: string; children: JSX.Element }) {
  return (
    // oxlint-disable-next-line jsx-a11y/no-noninteractive-tabindex -- a scrolling region must take focus to scroll by keyboard.
    <section class={styles.commands} tabindex={0} aria-label={props.label}>
      <pre>{props.children}</pre>
    </section>
  );
}
