"use client";

import {
  Area,
  AreaChart,
  Bar,
  BarChart,
  CartesianGrid,
  Cell,
  Legend,
  Line,
  LineChart,
  Pie,
  PieChart,
  PolarAngleAxis,
  PolarGrid,
  Radar,
  RadarChart,
  ResponsiveContainer,
  Scatter,
  ScatterChart,
  Tooltip,
  XAxis,
  YAxis
} from "recharts";

interface DataPoint {
  name: string;
  value: number;
  volume: number;
  momentum: number;
}

interface MultiChartGridProps {
  data: DataPoint[];
}

const pieColors = ["#1f8a70", "#f39c12", "#2a6f97", "#c0392b", "#287271"];

export function MultiChartGrid({ data }: MultiChartGridProps) {
  const pieData = data.slice(0, 5).map((item) => ({ name: item.name, value: Math.abs(item.value) + 1 }));

  return (
    <div className="grid grid-cols-12 gap-3.5">
      <div className="col-span-12 rounded-2xl border border-(--border) bg-(--panel) p-3.5 shadow-(--shadow) lg:col-span-6">
        <h3>Area Trend</h3>
        <div style={{ width: "100%", height: 220 }}>
          <ResponsiveContainer>
            <AreaChart data={data}>
              <CartesianGrid strokeDasharray="3 3" />
              <XAxis dataKey="name" />
              <YAxis />
              <Tooltip />
              <Area type="monotone" dataKey="value" stroke="#1f8a70" fill="#1f8a7040" />
            </AreaChart>
          </ResponsiveContainer>
        </div>
      </div>

      <div className="col-span-12 rounded-2xl border border-(--border) bg-(--panel) p-3.5 shadow-(--shadow) lg:col-span-6">
        <h3>Line Signal</h3>
        <div style={{ width: "100%", height: 220 }}>
          <ResponsiveContainer>
            <LineChart data={data}>
              <CartesianGrid strokeDasharray="3 3" />
              <XAxis dataKey="name" />
              <YAxis />
              <Tooltip />
              <Line type="monotone" dataKey="momentum" stroke="#f39c12" strokeWidth={3} dot={false} />
            </LineChart>
          </ResponsiveContainer>
        </div>
      </div>

      <div className="col-span-12 rounded-2xl border border-(--border) bg-(--panel) p-3.5 shadow-(--shadow) lg:col-span-4">
        <h3>Bar Volume</h3>
        <div style={{ width: "100%", height: 220 }}>
          <ResponsiveContainer>
            <BarChart data={data}>
              <CartesianGrid strokeDasharray="3 3" />
              <XAxis dataKey="name" />
              <YAxis />
              <Tooltip />
              <Bar dataKey="volume" fill="#2a6f97" radius={[6, 6, 0, 0]} />
            </BarChart>
          </ResponsiveContainer>
        </div>
      </div>

      <div className="col-span-12 rounded-2xl border border-(--border) bg-(--panel) p-3.5 shadow-(--shadow) lg:col-span-4">
        <h3>Pie Distribution</h3>
        <div style={{ width: "100%", height: 220 }}>
          <ResponsiveContainer>
            <PieChart>
              <Tooltip />
              <Legend />
              <Pie data={pieData} dataKey="value" nameKey="name" innerRadius={42} outerRadius={80}>
                {pieData.map((entry, index) => (
                  <Cell key={`${entry.name}-${index}`} fill={pieColors[index % pieColors.length]} />
                ))}
              </Pie>
            </PieChart>
          </ResponsiveContainer>
        </div>
      </div>

      <div className="col-span-12 rounded-2xl border border-(--border) bg-(--panel) p-3.5 shadow-(--shadow) lg:col-span-4">
        <h3>Radar Profile</h3>
        <div style={{ width: "100%", height: 220 }}>
          <ResponsiveContainer>
            <RadarChart data={data.slice(0, 6)}>
              <PolarGrid />
              <PolarAngleAxis dataKey="name" />
              <Tooltip />
              <Radar name="Signal" dataKey="momentum" stroke="#c0392b" fill="#c0392b55" />
            </RadarChart>
          </ResponsiveContainer>
        </div>
      </div>

      <div className="col-span-12 rounded-2xl border border-(--border) bg-(--panel) p-3.5 shadow-(--shadow)">
        <h3>Scatter Correlation</h3>
        <div style={{ width: "100%", height: 220 }}>
          <ResponsiveContainer>
            <ScatterChart>
              <CartesianGrid />
              <XAxis type="number" dataKey="value" name="value" />
              <YAxis type="number" dataKey="momentum" name="momentum" />
              <Tooltip cursor={{ strokeDasharray: "3 3" }} />
              <Scatter data={data} fill="#287271" />
            </ScatterChart>
          </ResponsiveContainer>
        </div>
      </div>
    </div>
  );
}

