import type { ReactNode } from "react";
import { Tab, TabList, TabPanel, Tabs } from "react-aria-components";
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
 * holders, how the toolkit's three parts work together, what the export gate
 * checks and the install commands, on one centred grid. Static markup apart
 * from the data holders. */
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
      <GateChecks />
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
            The export gate checks the results. Only what a person then approves
            leaves the server.
          </p>
        </section>
      </div>
    </section>
  );
}

/** The gate's rules, under the three parts so the panes stay short. */
function GateChecks() {
  return (
    <section
      className={`${styles.pane} ${styles.gate}`}
      aria-labelledby="gate-title"
    >
      <h2 id="gate-title">What the export gate checks</h2>
      <p>The gate checks the results and writes what can be exported:</p>
      <ul className={styles.checks}>
        <li>Only tables and columns declared beforehand pass.</li>
        <li>Nothing shaped like a personal identity number passes.</li>
        <li>
          By default, figures about fewer than 10 people are left out, counts
          get a little noise and statistics are rounded.
        </li>
      </ul>
      <p>If a check fails, nothing is exported.</p>
      <p>
        The gate follows the{" "}
        <a href="https://securedatagroup.org/sdc-handbook/">
          <cite>Handbook on Statistical Disclosure Control for Outputs</cite>
        </a>
        .
      </p>
    </section>
  );
}

/** The plugin, one tab per agent, then the local tools. */
function Install() {
  return (
    <section
      id="install"
      className={styles.pane}
      aria-labelledby="install-title"
    >
      <h2 id="install-title">Install</h2>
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
          <p>Add the catalog as a remote MCP server:</p>
          <Commands label="MCP server URL">
            <code>https://regkit.se/mcp</code>
          </Commands>
          <p>
            This gives the agent the catalog only, without the plugin's skills
            for projects, mock data and the export gate.
          </p>
        </TabPanel>
      </Tabs>
      <Tools />
    </section>
  );
}

/** The local tools, for where the agent cannot install them itself: Homebrew,
 * then the release's installer (the commands of plugins/regkit/README.md →
 * "Local tools"). */
function Tools() {
  return (
    <section className={styles.tools} aria-labelledby="tools-title">
      <h3 id="tools-title">Tools</h3>
      <p>
        <code>reg-mock</code> makes mock data, <code>reg-run</code> runs
        projects on a private research server and <code>reg-export-gate</code>{" "}
        is the export gate that <code>reg-run</code> uses. With the plugin, your
        agent installs them or gives you the command. A sandboxed agent without
        access to GitHub cannot install them, so install them before it starts.
      </p>
      <p>With Homebrew, on macOS (Apple silicon) and Linux:</p>
      <Commands label="Homebrew install command">
        <code>brew install adamaltmejd/tap/regkit</code>
      </Commands>
      <p>
        Update them with <code>brew upgrade regkit</code>.
      </p>
      <p>
        Without Homebrew, this installs or updates them in{" "}
        <code>~/.local/bin</code> and checks each file against the release's{" "}
        <code>SHA256SUMS</code>:
      </p>
      <Commands label="Installer commands">
        <code>f=$(mktemp) &amp;&amp;</code>
        <code>
          {
            '  curl -fsSLo "$f" https://github.com/adamaltmejd/registry-research-toolkit/releases/latest/download/install.sh &&'
          }
        </code>
        <code>{'  sh "$f"'}</code>
      </Commands>
      <p>
        On Windows only <code>reg-mock</code> is available:{" "}
        <a href="https://github.com/adamaltmejd/registry-research-toolkit#mock-data">
          download it from GitHub
        </a>
        .
      </p>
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
