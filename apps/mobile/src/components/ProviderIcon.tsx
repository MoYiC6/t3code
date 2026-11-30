import { Defs, LinearGradient, Path, Stop, Svg } from "react-native-svg";
import { View } from "react-native";
import {
  normalizeProviderAccentColor,
  providerAccentForegroundColor,
  providerInstanceInitials,
} from "@t3tools/client-runtime/state/provider-instance-display";
import { useId } from "react";
import { useAppearancePreferences } from "../features/settings/appearance/AppearancePreferencesProvider";
import { AppText as Text } from "./ui/AppText";
import { cn } from "../lib/cn";
import { getProviderClient, openRouterIcon } from "@t3tools/client-runtime/provider-clients";

type ProviderIconProps = {
  readonly provider: string | null | undefined;
  readonly iconUrl?: string | null | undefined;
  readonly size?: number;
};

export function ProviderIcon(props: ProviderIconProps) {
  const { themeAppearance } = useAppearancePreferences();
  const isDarkMode = themeAppearance === "dark";
  const gradientId = useId();
  const size = props.size ?? 16;

  const packageIcon =
    props.provider === "openrouter" ? openRouterIcon : getProviderClient(props.provider)?.icon;
  if (packageIcon) {
    const themeFill = (fill: { readonly light: string; readonly dark: string }) =>
      isDarkMode ? fill.dark : fill.light;
    return (
      <Svg width={size} height={size} viewBox={packageIcon.viewBox} fill="none">
        <Defs>
          {packageIcon.paths.map((path, index) =>
            path.gradient ? (
              <LinearGradient
                key={path.d}
                id={`${gradientId}-${index}`}
                x1={path.gradient.x1}
                y1={path.gradient.y1}
                x2={path.gradient.x2}
                y2={path.gradient.y2}
                gradientUnits="userSpaceOnUse"
              >
                {path.gradient.stops.map((stop) => (
                  <Stop key={stop.offset} offset={stop.offset} stopColor={stop.color} />
                ))}
              </LinearGradient>
            ) : null,
          )}
        </Defs>
        {packageIcon.paths.map((path, index) => (
          <Path
            key={path.d}
            d={path.d}
            fillRule={path.fillRule}
            fill={
              path.gradient
                ? `url(#${gradientId}-${index})`
                : themeFill(path.fill ?? packageIcon.fill)
            }
          />
        ))}
      </Svg>
    );
  }

  return <View style={{ width: size, height: size }} />;
}

export function ProviderInstanceIcon(props: {
  readonly iconUrl?: string | null;
  readonly provider: string | null | undefined;
  readonly size?: number;
  readonly displayName: string;
  readonly accentColor?: string;
  readonly showBadge?: boolean;
  readonly surfaceColor?: string;
}) {
  const accentColor = normalizeProviderAccentColor(props.accentColor);
  return (
    <View style={{ position: "relative" }}>
      <View style={{ opacity: 0.6 }}>
        <ProviderIcon iconUrl={props.iconUrl} provider={props.provider} size={props.size} />
      </View>
      {props.showBadge ? (
        // An absolute badge alone is capped at icon width and clips initials.
        <View
          pointerEvents="none"
          style={{ position: "absolute", right: -3, bottom: -3, width: 32, alignItems: "flex-end" }}
        >
          <View
            className={cn(!accentColor && "bg-card", !props.surfaceColor && "border-screen")}
            style={{
              height: 12,
              minWidth: 12,
              paddingHorizontal: 2,
              borderRadius: 999,
              borderWidth: 1,
              ...(props.surfaceColor ? { borderColor: props.surfaceColor } : {}),
              // An undefined inline key still overrides the className color when styles merge.
              ...(accentColor ? { backgroundColor: accentColor } : {}),
              alignItems: "center",
              justifyContent: "center",
            }}
          >
            <Text
              className={accentColor ? undefined : "text-foreground-muted"}
              style={{
                fontSize: 7,
                fontWeight: "600",
                lineHeight: 9,
                ...(accentColor ? { color: providerAccentForegroundColor(accentColor) } : {}),
              }}
            >
              {providerInstanceInitials(props.displayName)}
            </Text>
          </View>
        </View>
      ) : null}
    </View>
  );
}
