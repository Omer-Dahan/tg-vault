import type { Metadata } from "next";
import { Rubik } from "next/font/google";
import "./globals.css";

// Rubik ships a real Hebrew cut, so Hebrew and Latin share one set of metrics.
const rubik = Rubik({
  subsets: ["hebrew", "latin"],
  weight: ["400", "500", "700"],
  variable: "--font-rubik",
});

export const metadata: Metadata = {
  title: "tgvault · בקרה",
  description: "ממשק בקרה ל-tgvault",
};

export default function RootLayout({
  children,
}: {
  children: React.ReactNode;
}) {
  return (
    <html lang="he" dir="rtl" className={rubik.variable}>
      <body className="font-[family-name:var(--font-rubik)] antialiased">
        {children}
      </body>
    </html>
  );
}
