import type { SetShow } from "./api";

/** A group's lanes: each member titled by its varying facets, else its name. */
export function groupLanes(node: SetShow) {
  const axes = node.axes.flatMap((axis) => {
    const facets = node.members.map((member) =>
      member.facets.find((facet) => facet.axis === axis.id),
    );
    if (!facets.some((facet) => facet !== undefined)) return [];
    return [
      {
        ...axis,
        varying: new Set(facets.map((facet) => facet?.value)).size > 1,
        value: facets[0]?.label,
      },
    ];
  });
  const varying = axes.filter((axis) => axis.varying);
  // A lane's title is its varying facets, else its name; the line under it is
  // the name, or the column names where title and name repeat another lane's.
  const titled = node.members.map((member) => {
    const facets = varying.flatMap((axis) => {
      const label = member.facets.find(
        (facet) => facet.axis === axis.id,
      )?.label;
      return label ? [label] : [];
    });
    return {
      member,
      title: facets.length ? facets.join(", ") : member.name,
      name: facets.length ? member.name : null,
    };
  });
  const seen = new Map<string, number>();
  for (const { title, name } of titled) {
    const key = JSON.stringify([title, name]);
    seen.set(key, (seen.get(key) ?? 0) + 1);
  }
  const lanes = titled.map(({ member, title, name }) => {
    const repeated = (seen.get(JSON.stringify([title, name])) ?? 0) > 1;
    const spellings = [
      ...new Set(member.segments.map((segment) => segment.column)),
    ].join(", ");
    return {
      member,
      title,
      sub:
        repeated && spellings
          ? name
            ? { text: `${name}, ${spellings}` }
            : { text: spellings, mono: true }
          : name
            ? { text: name }
            : null,
    };
  });
  return { axes, lanes };
}
