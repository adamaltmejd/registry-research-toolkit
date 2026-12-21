import type { ReactNode } from "react";
import {
  Button,
  Dialog,
  DialogTrigger,
  Heading,
  Popover,
  Tab,
  TabList,
  TabPanel,
  Tabs,
} from "react-aria-components";
import { catalogHref } from "./catalog";
import {
  CLASSIFICATIONS,
  CLASSIFICATIONS_LABEL,
  catalogRootChildren,
} from "./catalog_names";
import styles from "./Landing.module.css";
import { Skeleton } from "./ui/Skeleton";
import { StatusRow } from "./ui/StatusRow";
import { useCatalogRead } from "./use_store_read";

/** regkit.se's start page (frontend/DESIGN.md → "Home"): the title, the data
 * holders, how the toolkit's three parts work together and the install
 * commands, on one centred grid. Static markup apart from the data holders. */
export function Landing() {
  return (
    <article className={styles.page}>
      <header className={styles.hero}>
        <h1 className={styles.title}>Register Research Toolkit</h1>
        <p className={styles.lead}>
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
 * register column's order, then the classifications. */
function DataHolders() {
  const root = useCatalogRead(catalogRootChildren, undefined);
  return (
    <section
      id="holders"
      className={styles.pane}
      aria-labelledby="holders-title"
      aria-busy={root.loading || undefined}
    >
      <div className={styles.paneHead}>
        <h2 id="holders-title">Browse by data holder</h2>
        <p>Or search for a register or variable at the top of the page.</p>
      </div>
      {root.loading ? (
        <Skeleton count={4} />
      ) : root.value === null ? (
        <StatusRow tone="error">
          The data holders did not load. Reload the page to try again.
        </StatusRow>
      ) : (
        <ul className={styles.holders}>
          {root.value.map((provider) => (
            <li key={provider.fqid}>
              <a href={catalogHref(provider.fqid)}>
                {provider.name ?? provider.fqid}
              </a>
              <span className={styles.count}>
                {provider.registers.length === 1
                  ? "1 register"
                  : `${provider.registers.length} registers`}
              </span>
            </li>
          ))}
          <li key={CLASSIFICATIONS}>
            <a href={catalogHref(CLASSIFICATIONS)}>{CLASSIFICATIONS_LABEL}</a>
          </li>
        </ul>
      )}
    </section>
  );
}

/** The three parts are the diagram: three panes joined by labelled arrows,
 * in a row where they fit and a column on a phone. */
function Parts() {
  return (
    <section className={styles.how} aria-labelledby="how-title">
      <h2 id="how-title">How it works</h2>
      <div className={styles.parts}>
        <section className={`${styles.pane} ${styles.part}`}>
          <h3>Find data in the catalog</h3>
          <p>
            Registers, variables, value codes and years from SCB,
            Socialstyrelsen and other data holders, with their documentation. It
            holds no personal data.
          </p>
          <p>
            Agents read it over MCP, at <code>https://regkit.se/mcp</code>.
          </p>
          <p className={styles.more}>
            <a href="#holders">Browse the catalog</a>
          </p>
        </section>
        <div className={styles.edge}>
          <span>metadata</span>
          <span className={styles.arrow} aria-hidden="true" />
        </div>
        <section className={`${styles.pane} ${styles.part}`}>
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
          <p className={styles.more}>
            <a href="#install">Install</a>
          </p>
        </section>
        <div className={`${styles.edge} ${styles.both}`}>
          <span>code</span>
          <span className={styles.arrow} aria-hidden="true" />
          <span
            className={`${styles.arrow} ${styles.back}`}
            aria-hidden="true"
          />
          <span>approved results</span>
        </div>
        <section className={`${styles.pane} ${styles.part}`}>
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
    <DialogTrigger>
      <Button className={styles.term}>export gate</Button>
      <Popover
        // The edge gap the popover's CSS width leaves (spacing.4).
        containerPadding={16}
        className={({ isEntering, isExiting }) =>
          `${styles.popover} ${isEntering ? "motion-rise-in" : ""} ${isExiting ? "motion-rise-out" : ""}`
        }
        style={{ zIndex: "var(--z-popover)" }}
      >
        <Dialog className={styles.gate}>
          <Heading slot="title">What the export gate checks</Heading>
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
        </Dialog>
      </Popover>
    </DialogTrigger>
  );
}

/** The agent plugin, one tab per agent, then the local tools (their details
 * are in plugins/regkit/README.md → "Local tools"). */
function Install() {
  return (
    <section
      id="install"
      className={styles.pane}
      aria-labelledby="install-title"
    >
      <h2 id="install-title">Install</h2>
      <AgentPlugin />
      <Tools />
    </section>
  );
}

function AgentPlugin() {
  return (
    <section className={styles.subsection} aria-labelledby="plugin-title">
      <h3 id="plugin-title">Agent plugin</h3>
      <Tabs>
        <TabList aria-label="Agent" className={styles.tabList}>
          <Tab id="claude" className={styles.tab}>
            Claude Code
          </Tab>
          <Tab id="codex" className={styles.tab}>
            Codex
          </Tab>
          <Tab id="other" className={styles.tab}>
            Other agents
          </Tab>
        </TabList>
        <TabPanel id="claude" className={styles.panel}>
          <p>In a terminal:</p>
          <Commands label="Claude Code install commands">
            <code>
              claude plugin marketplace add
              adamaltmejd/registry-research-toolkit
            </code>
            <code>claude plugin install regkit@regkit</code>
          </Commands>
        </TabPanel>
        <TabPanel id="codex" className={styles.panel}>
          <p>In a terminal:</p>
          <Commands label="Codex install commands">
            <code>
              codex plugin marketplace add adamaltmejd/registry-research-toolkit
            </code>
            <code>codex plugin add regkit@registry-research-toolkit</code>
          </Commands>
        </TabPanel>
        <TabPanel id="other" className={styles.panel}>
          <p>
            Add this URL as a remote MCP server for the catalog, without the
            plugin's skills.
          </p>
          <Commands label="MCP server URL">
            <code>https://regkit.se/mcp</code>
          </Commands>
        </TabPanel>
      </Tabs>
    </section>
  );
}

function Tools() {
  return (
    <section className={styles.subsection} aria-labelledby="tools-title">
      <h3 id="tools-title">Tools</h3>
      <p>
        Command-line tools that make mock data and run projects on a private
        research server.
      </p>
      <Commands label="Homebrew install command">
        <code>brew install adamaltmejd/tap/regkit</code>
      </Commands>
      <p>On Windows, use WSL and install with Homebrew there.</p>
    </section>
  );
}

/** A block of commands, one `<code>` per line with no text between them:
 * a copy reads as the lines shown. A command never wraps (a break at a hyphen reads as two words): the block
 * scrolls, so it is a named, focusable region a keyboard can scroll (axe
 * scrollable-region-focusable). */
function Commands({ label, children }: { label: string; children: ReactNode }) {
  return (
    // oxlint-disable-next-line jsx-a11y/no-noninteractive-tabindex -- a scrolling region must take focus to scroll by keyboard.
    <section className={styles.commands} tabIndex={0} aria-label={label}>
      <pre>{children}</pre>
    </section>
  );
}
