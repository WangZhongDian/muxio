import { defineConfig } from 'vitepress'

const repo = 'https://github.com/WangZhongDian/muxio'
const base = process.env.MUXIO_DOCS_BASE || '/'

/**
 * MiniSearch tokenizer that keeps CJK text searchable.
 * Latin text is split on whitespace/punctuation as usual; CJK runs are indexed
 * as both single characters and bigrams. The query goes through the same
 * function, so a two-character query matches documents containing that pair.
 */
function tokenize(text: string): string[] {
  const tokens: string[] = []
  for (const part of text.toLowerCase().split(/[\s\p{P}\p{S}]+/u)) {
    if (part === '') continue
    if (/[\u3400-\u4dbf\u4e00-\u9fff]/.test(part)) {
      const chars = Array.from(part)
      for (let i = 0; i < chars.length; i += 1) {
        tokens.push(chars[i])
        if (i + 1 < chars.length) tokens.push(chars[i] + chars[i + 1])
      }
    } else {
      tokens.push(part)
    }
  }
  return tokens
}

export default defineConfig({
  lang: 'zh-CN',
  title: 'Muxio',
  description: '无依赖、header-only 的 C++23 异步运行时',
  cleanUrls: true,
  lastUpdated: true,

  head: [
    ['link', { rel: 'icon', type: 'image/svg+xml', href: `${base}logo.svg` }],
    ['meta', { name: 'theme-color', content: '#4f7cff' }],
    ['meta', { property: 'og:type', content: 'website' }],
    ['meta', { property: 'og:title', content: 'Muxio — C++23 异步运行时' }],
    [
      'meta',
      {
        property: 'og:description',
        content: '无依赖、header-only、基于无栈协程的 C++23 异步运行时',
      },
    ],
  ],

  // 本地预览使用根路径 `/`；GitHub Pages 通过 `MUXIO_DOCS_BASE=/muxio/` 部署到子路径。
  base,

  markdown: {
    lineNumbers: true,
  },

  themeConfig: {
    logo: '/logo.svg',

    nav: [
      { text: '使用者指南', link: '/guide/', activeMatch: '^/guide/' },
      { text: '贡献者指南', link: '/contributing/', activeMatch: '^/contributing/' },
    ],

    sidebar: {
      '/guide/': [
        {
          text: '开始使用',
          items: [
            { text: '指南概览', link: '/guide/' },
            { text: '安装与第一个程序', link: '/guide/getting-started' },
            { text: '运行时与调度器', link: '/guide/runtime' },
          ],
        },
        {
          text: '核心模型',
          items: [
            { text: '任务与结构化并发', link: '/guide/tasks' },
            { text: '错误处理与 flow', link: '/guide/errors' },
            { text: '取消、超时与定时器', link: '/guide/cancellation' },
            { text: '同步原语', link: '/guide/sync' },
            { text: '通道', link: '/guide/channels' },
            { text: '阻塞池', link: '/guide/blocking' },
          ],
        },
        {
          text: '系统与网络',
          items: [
            { text: '网络编程', link: '/guide/networking' },
            { text: '文件、信号与进程', link: '/guide/system' },
          ],
        },
        {
          text: '实践',
          items: [{ text: '常见模式与配方', link: '/guide/cookbook' }],
        },
      ],

      '/contributing/': [
        {
          text: '参与贡献',
          items: [
            { text: '贡献指南', link: '/contributing/' },
            { text: '构建、测试与基准', link: '/contributing/build' },
            { text: '编码规范', link: '/contributing/style' },
          ],
        },
        {
          text: '理解实现',
          items: [
            { text: '架构总览', link: '/contributing/architecture' },
            { text: '代码结构与模块职责', link: '/contributing/layout' },
            { text: '任务生命周期与热路径', link: '/contributing/internals' },
            { text: 'I/O 后端与平台移植', link: '/contributing/io-backends' },
          ],
        },
      ],
    },

    socialLinks: [{ icon: 'github', link: repo }],

    editLink: {
      pattern: `${repo}/edit/main/docs/:path`,
      text: '在 GitHub 上编辑此页',
    },

    outline: { level: [2, 3], label: '本页目录' },
    docFooter: { prev: '上一篇', next: '下一篇' },
    lastUpdated: {
      text: '最后更新',
      formatOptions: { dateStyle: 'short', timeStyle: 'short' },
    },
    darkModeSwitchLabel: '外观',
    lightModeSwitchTitle: '切换到浅色模式',
    darkModeSwitchTitle: '切换到深色模式',
    sidebarMenuLabel: '目录',
    returnToTopLabel: '回到顶部',
    externalLinkIcon: true,

    footer: {
      message: '无依赖 · header-only · C++23',
      copyright: 'Muxio',
    },

    search: {
      provider: 'local',
      options: {
        miniSearch: {
          options: { tokenize },
          searchOptions: {
            fuzzy: 0.2,
            prefix: true,
            boost: { title: 4, text: 2, titles: 1 },
          },
        },
        translations: {
          button: { buttonText: '搜索', buttonAriaLabel: '搜索文档' },
          modal: {
            displayDetails: '显示详细列表',
            resetButtonTitle: '清除查询条件',
            backButtonTitle: '关闭搜索',
            noResultsText: '没有找到结果',
            footer: {
              selectText: '选择',
              selectKeyAriaLabel: '回车',
              navigateText: '切换',
              navigateUpKeyAriaLabel: '上箭头',
              navigateDownKeyAriaLabel: '下箭头',
              closeText: '关闭',
              closeKeyAriaLabel: 'Esc',
            },
          },
        },
      },
    },
  },
})
